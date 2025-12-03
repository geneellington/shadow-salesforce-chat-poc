// src/app.js (CommonJS, uses built-in aws-sdk v2)

const AWS = require('aws-sdk');
const WebSocket = require('ws');  // 👈 new

const ddb = new AWS.DynamoDB();
const connect = new AWS.Connect();
const connectParticipant = new AWS.ConnectParticipant();

const TABLE_NAME = process.env.TABLE_NAME;
const CONNECT_INSTANCE_ID = process.env.CONNECT_INSTANCE_ID;

// Hard-code for now (already working)
const SHADOW_FLOW_ID = "0d01c19d-62ef-4b47-b021-8a4949d9038a";

exports.handler = async (event) => {
  console.log("Incoming event:", JSON.stringify(event, null, 2));

  let body;
  try {
    body = typeof event.body === "string" ? JSON.parse(event.body) : event.body;
  } catch (err) {
    console.error("Failed to parse body", err);
    return {
      statusCode: 400,
      body: JSON.stringify({ error: "Invalid JSON body" }),
    };
  }

  const { sfChatId, eventType, from, text, timestamp } = body || {};

  if (!sfChatId || !eventType) {
    return {
      statusCode: 400,
      body: JSON.stringify({ error: "sfChatId and eventType are required" }),
    };
  }

  try {
    switch (eventType) {
      case "session_start":
        await handleSessionStart(sfChatId);
        break;
      case "message":
        await handleMessage(sfChatId, from, text, timestamp);
        break;
      case "session_end":
        await handleSessionEnd(sfChatId);
        break;
      default:
        console.warn("Unknown eventType:", eventType);
    }

    return {
      statusCode: 200,
      body: JSON.stringify({ ok: true }),
    };
  } catch (err) {
    console.error("Handler error:", err);
    return {
      statusCode: 500,
      body: JSON.stringify({ error: "Internal error", details: err.message }),
    };
  }
};

async function handleSessionStart(sfChatId) {
  console.log("handleSessionStart", sfChatId);
  console.log("Using InstanceId:", CONNECT_INSTANCE_ID);
  console.log("Using ContactFlowId:", SHADOW_FLOW_ID);

  // 1) Start the chat contact
  const startParams = {
    InstanceId: CONNECT_INSTANCE_ID,
    ContactFlowId: SHADOW_FLOW_ID,
    Attributes: {
      sfChatId,
      source: "SalesforceChat",
    },
    ParticipantDetails: {
      DisplayName: "SF-Customer",
    },
  };

  console.log("Calling StartChatContact...");
  const startResp = await connect.startChatContact(startParams).promise();
  console.log(
    "StartChatContact response:",
    JSON.stringify(startResp, null, 2)
  );

  const { ContactId, ParticipantToken } = startResp;

  // 2) Create a participant connection (WS + creds)
  console.log("Calling CreateParticipantConnection...");
  const connResp = await connectParticipant
    .createParticipantConnection({
      Type: ["WEBSOCKET", "CONNECTION_CREDENTIALS"],
      ParticipantToken,
    })
    .promise();

  console.log(
    "CreateParticipantConnection response:",
    JSON.stringify(connResp, null, 2)
  );

  const { Websocket } = connResp;
  const wsUrl = Websocket && Websocket.Url;

  // 2a) Shadow WebSocket client: subscribe + send a test chat message
  if (wsUrl) {
    console.log("Opening shadow WebSocket to:", wsUrl);

    await new Promise((resolve) => {
      const ws = new WebSocket(wsUrl);

      const openTimeout = setTimeout(() => {
        console.warn("WS: timeout waiting for open");
        try { ws.close(); } catch (e) {}
        resolve();
      }, 8000);

      ws.on("open", () => {
        clearTimeout(openTimeout);
        console.log("WS: opened, sending aws/subscribe");

        const subscribePayload = JSON.stringify({
          topic: "aws/subscribe",
          content: {
            topics: ["aws/chat"],
          },
        });
        ws.send(subscribePayload);

        // Send a test message into the chat via WebSocket,
        // so it appears in the transcript.
        const chatPayload = JSON.stringify({
          topic: "aws/chat",
          contentType: "text/plain",
          content: `Shadow chat test for sfChatId ${sfChatId} at ${new Date().toISOString()}`,
        });
        console.log("WS: sending test chat message");
        ws.send(chatPayload);

        // Give it a couple seconds to process messages, then close.
        setTimeout(() => {
          console.log("WS: closing shadow client connection");
          ws.close();
          resolve();
        }, 3000);
      });

      ws.on("message", (data) => {
        try {
          console.log("WS: message from Connect:", data.toString());
        } catch {
          console.log("WS: message from Connect (non-string)");
        }
      });

      ws.on("error", (err) => {
        console.error("WS: error", err);
        clearTimeout(openTimeout);
        resolve();
      });

      ws.on("close", (code, reason) => {
        console.log("WS: closed", code, reason?.toString());
        clearTimeout(openTimeout);
      });
    });
  } else {
    console.warn("No Websocket.Url returned from createParticipantConnection");
  }

  // 3) Store mapping in DynamoDB
  console.log("Putting item into DynamoDB...");
  const putParams = {
    TableName: TABLE_NAME,
    Item: {
      sfChatId: { S: sfChatId },
      connectContactId: { S: ContactId },
      state: { S: "OPEN" },
      createdAt: { S: new Date().toISOString() },
    },
  };

  await ddb.putItem(putParams).promise();
  console.log("DDB putItem complete for sfChatId", sfChatId);
}


async function handleMessage(sfChatId, from, text, timestamp) {
  console.log("handleMessage (stub)", sfChatId, from, text, timestamp);

  // TODO (later):
  // 1. Look up mapping from DynamoDB
  // 2. Use ConnectParticipant APIs to SendMessage
  // For now, just log so we can verify wiring.
}

async function handleSessionEnd(sfChatId) {
  console.log("handleSessionEnd (stub)", sfChatId);

  // TODO (later):
  // 1. Look up mapping from DynamoDB
  // 2. Disconnect participants / mark CLOSED
  // For now, just log.
}
