// src/app.js (CommonJS, Node.js 20, aws-sdk v2)

const AWS = require("aws-sdk");
const WebSocket = require("ws");

const ddb = new AWS.DynamoDB();
const connect = new AWS.Connect();
const connectParticipant = new AWS.ConnectParticipant();

const TABLE_NAME = process.env.TABLE_NAME;
const CONNECT_INSTANCE_ID = process.env.CONNECT_INSTANCE_ID;
const SHADOW_FLOW_ID = process.env.SHADOW_FLOW_ID;

// Entry point
exports.handler = async (event) => {
  console.log("Incoming event:", JSON.stringify(event, null, 2));

  try {
    const body = event.body ? JSON.parse(event.body) : {};
    const { sfChatId, eventType } = body;

    if (!sfChatId || !eventType) {
      console.warn("Missing sfChatId or eventType in request body");
      return jsonResponse(400, {
        error: "sfChatId and eventType are required",
      });
    }

    switch (eventType) {
      case "session_start":
        await handleSessionStart(sfChatId, body);
        break;

      case "customer_message":
        await handleMessage(sfChatId, "customer", body);
        break;

      case "agent_message":
        await handleMessage(sfChatId, "agent", body);
        break;

      case "session_end":
        await handleSessionEnd(sfChatId, body);
        break;

      default:
        console.warn("Unknown eventType:", eventType);
        return jsonResponse(400, { error: "Unknown eventType" });
    }

    return jsonResponse(200, { ok: true });
  } catch (err) {
    console.error("Handler error:", err);
    return jsonResponse(500, {
      error: "Internal error",
      details: process.env.DEBUG === "true" ? String(err) : "See logs",
    });
  }
};

function jsonResponse(statusCode, body) {
  return {
    statusCode,
    headers: {
      "Content-Type": "application/json",
    },
    body: JSON.stringify(body),
  };
}

/**
 * SESSION START
 *
 * For now:
 * - StartChatContact (customer participant)
 * - CreateParticipantConnection
 * - Open a shadow WebSocket client and subscribe to aws/chat
 * - Store mapping in DynamoDB
 *
 * Later:
 * - We'll also CreateParticipant for the Salesforce side and store both tokens.
 */
// at top of file you should already have:
// const AWS = require("aws-sdk");
// const WebSocket = require("ws");
// const connect = new AWS.Connect();
// const connectParticipant = new AWS.ConnectParticipant();
// const ddb = new AWS.DynamoDB();

async function handleSessionStart(sfChatId) {
  console.log("handleSessionStart", sfChatId);
  console.log("Using InstanceId:", CONNECT_INSTANCE_ID);
  console.log("Using ContactFlowId:", SHADOW_FLOW_ID);

  // 1) Start the chat contact (this should trigger the chat contact flow)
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

  const startResp = await connect.startChatContact(startParams).promise();
  console.log("StartChatContact response:", JSON.stringify(startResp, null, 2));

  const { ContactId, ParticipantToken } = startResp;

  // 2) Create participant connection with WEBSOCKET + CONNECTION_CREDENTIALS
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

  const { Websocket, ConnectionCredentials } = connResp;
  const wsUrl = Websocket?.Url;
  const connectionToken = ConnectionCredentials?.ConnectionToken;

  // 3) Open a short-lived WebSocket and subscribe to aws/chat
  if (wsUrl) {
    console.log("Opening shadow WebSocket to:", wsUrl);
    const ws = new WebSocket(wsUrl);

    ws.on("open", () => {
      console.log("WS: opened, sending aws/subscribe");
      ws.send(
        JSON.stringify({
          topic: "aws/subscribe",
          content: {
            topics: ["aws/chat"],
          },
        })
      );
      // Optional: send an initial message once subscribed via HTTP
    });

    ws.on("message", (data) => {
      try {
        const msg = JSON.parse(data.toString());
        console.log("WS: message from Connect:", JSON.stringify(msg, null, 2));
      } catch (e) {
        console.warn("WS: failed to parse message", e);
      }
    });

    ws.on("close", (code, reason) => {
      console.log("WS: closed", code, reason?.toString("utf8") || "");
    });

    ws.on("error", (err) => {
      console.error("WS: error", err);
    });

    // IMPORTANT: don't keep Lambda open forever — close after a few seconds
    setTimeout(() => {
      console.log("WS: closing shadow client connection");
      ws.close();
    }, 3000);
  } else {
    console.warn("No Websocket URL returned from createParticipantConnection");
  }

  // 4) Optionally send a test message as the customer over HTTP
  // After createParticipantConnection:
  
  if (connectionToken) {
    // Simple helper to sleep inside async/await
    const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

    const messages = [
      `I am not happy with my service. Shadow msg #1 for ${sfChatId} at ${new Date().toISOString()}`,
      `I appreciate your support.Shadow msg #2 for ${sfChatId} after 5 seconds`,
      `Thank you for your support. Shadow msg #3 for ${sfChatId} after 10 seconds`,
    ];

    for (const msg of messages) {
      await connectParticipant
        .sendMessage({
          ConnectionToken: connectionToken,
          ContentType: "text/plain",
          Content: msg,
        })
        .promise();

      console.log("Sent shadow message:", msg);

      // Wait 5 seconds between messages
      await sleep(5000);
    }
  } else {
    console.warn("No ConnectionToken returned from createParticipantConnection");
  }

  // 5) Store mapping in DynamoDB
  const putParams = {
    TableName: TABLE_NAME,
    Item: {
      sfChatId:              { S: sfChatId },
      connectContactId:      { S: ContactId },
      customerParticipantToken: { S: ParticipantToken }, // << NEW
      state:                 { S: "OPEN" },
      createdAt:             { S: new Date().toISOString() },
    },
  };

  console.log("DDB putParams:", JSON.stringify(putParams, null, 2));
  await ddb.putItem(putParams).promise();
  console.log("DDB putItem complete for sfChatId", sfChatId);

}

/**
 * MESSAGE HANDLER (stub for now)
 *
 * direction = "customer" | "agent"
 * Later this will:
 * - Look up tokens from DynamoDB
 * - Use connect-participant.sendMessage with the right token
 */
async function handleMessage(sfChatId, direction, payload) {
  console.log("handleMessage", { sfChatId, direction, payload });

  // 1) Extract message text from payload
  //    (you can rename this later to match Salesforce's real shape)
  const text = payload.text || payload.message || payload.content;
  if (!text) {
    console.warn("No message text provided in payload");
    throw new Error("Missing message text in payload");
  }

  // 2) Look up existing chat row in DynamoDB
  const getResp = await ddb
    .getItem({
      TableName: TABLE_NAME,
      Key: {
        sfChatId: { S: sfChatId },
      },
    })
    .promise();

  if (!getResp.Item) {
    console.error("No DDB item found for sfChatId", sfChatId);
    throw new Error("Unknown sfChatId");
  }

  // For now we only support the "customer" participant created in session_start.
  // Later, we will add agentParticipantToken and branch based on `direction`.
  const customerTokenAttr = getResp.Item.customerParticipantToken;
  if (!customerTokenAttr || !customerTokenAttr.S) {
    console.error(
      "No customerParticipantToken on item for sfChatId",
      sfChatId
    );
    throw new Error("Customer participant not initialized");
  }

  const participantToken = customerTokenAttr.S;
  console.log(
    "Using participantToken (customer) for sfChatId",
    sfChatId
  );

  // 3) Create a fresh participant connection (CONNECTION_CREDENTIALS only)
  const connResp = await connectParticipant
    .createParticipantConnection({
      Type: ["CONNECTION_CREDENTIALS"],
      ParticipantToken: participantToken,
    })
    .promise();

  console.log(
    "createParticipantConnection (message) response:",
    JSON.stringify(connResp, null, 2)
  );

  const connectionToken =
    connResp.ConnectionCredentials &&
    connResp.ConnectionCredentials.ConnectionToken;

  if (!connectionToken) {
    console.error(
      "No ConnectionToken returned when creating participant connection"
    );
    throw new Error("Failed to create participant connection");
  }

  // 4) Send the message as this participant
  await connectParticipant
    .sendMessage({
      ConnectionToken: connectionToken,
      ContentType: "text/plain",
      Content: text,
    })
    .promise();

  console.log(
    `Sent ${direction} message for sfChatId ${sfChatId}:`,
    text
  );
}


/**
 * SESSION END HANDLER (stub for now)
 *
 * Later this will:
 * - Look up tokens in DynamoDB
 * - Call DisconnectParticipant
 * - Mark state = CLOSED
 */
async function handleSessionEnd(sfChatId, payload) {
  console.log("handleSessionEnd", { sfChatId, payload });

  // For now, just log. We'll:
  // 1) Look up mapping in DynamoDB
  // 2) Disconnect Salesforce-side participant (and maybe customer)
  // 3) Update state to CLOSED
}
