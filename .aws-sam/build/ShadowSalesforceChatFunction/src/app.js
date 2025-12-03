// src/app.js
// Shadow Salesforce Chat PoC
//
// Overview:
//   Lambda behind API Gateway that starts an Amazon Connect chat contact,
//   adds a secondary participant (ShadowBot), and sends messages on both
//   the customer and bot/agent legs. Also serves a small HTML test UI.
//
// Endpoints:
//   GET  /sf-chat-events          -> returns embedded shadow chat demo HTML
//   OPTIONS /sf-chat-events       -> CORS preflight
//   POST /sf-chat-events          -> JSON API with eventType:
//       - "session_start": start chat, create customer participant + WS, write DDB row (PENDING_BOT)
//       - "bot_join":      CreateParticipant(CUSTOM_BOT), create bot connection, update DDB (OPEN)
//       - "customer_message": SendMessage on customer leg
//       - "agent_message":    SendMessage on bot/agent leg
//
// DynamoDB (TABLE_NAME = SfChatMirrorTable):
//   PK: sfChatId (string)
//   Attributes:
//     - sfChatId
//     - connectContactId
//     - customerParticipantToken
//     - customerConnectionToken
//     - botParticipantToken (after bot_join)
//     - botConnectionToken (after bot_join)
//     - state: "PENDING_BOT" | "OPEN"
//     - createdAt: ISO timestamp
//
// Required env vars:
//   - TABLE_NAME
//   - CONNECT_INSTANCE_ID
//   - SHADOW_FLOW_ID
//   - CHAT_STREAMING_SNS_ARN (optional; enables StartContactStreaming)
//   - CORS_ORIGIN (optional; defaults to "*")
//
// Notes:
//   - Multi-party chat + enhanced chat monitoring must be enabled on the Connect instance.
//   - Bot join currently occurs via explicit "bot_join" event, not automatically.
// src/app.js

"use strict";

const AWS = require("aws-sdk");

const {
  ConnectClient,
  StartChatContactCommand,
  StartContactStreamingCommand,
  CreateParticipantCommand,
} = require("@aws-sdk/client-connect");

const {
  ConnectParticipantClient,
  CreateParticipantConnectionCommand,
  SendMessageCommand,
} = require("@aws-sdk/client-connectparticipant");

const ddb = new AWS.DynamoDB();

const REGION =
  process.env.AWS_REGION ||
  process.env.AWS_DEFAULT_REGION ||
  "us-east-1";

const connect = new ConnectClient({ region: REGION });
const connectParticipant = new ConnectParticipantClient({ region: REGION });

// Env
const TABLE_NAME = process.env.TABLE_NAME;
const CONNECT_INSTANCE_ID = process.env.CONNECT_INSTANCE_ID;
const SHADOW_FLOW_ID = process.env.SHADOW_FLOW_ID;
const CHAT_STREAMING_SNS_ARN = process.env.CHAT_STREAMING_SNS_ARN;

function jsonResponse(statusCode, bodyObj) {
  return {
    statusCode,
    headers: {
      "Content-Type": "application/json",
      "Access-Control-Allow-Origin": process.env.CORS_ORIGIN || "*",
      "Access-Control-Allow-Methods": "OPTIONS,POST",
      "Access-Control-Allow-Headers": "Content-Type,Authorization",
    },
    body: JSON.stringify(bodyObj),
  };
}

const DEMO_HTML = `<!doctype html>
<html>
<head>
  <meta charset="utf-8" />
  <title>Shadow Chat Demo</title>
  <style>
    body { font-family: system-ui, sans-serif; margin: 16px; }
    label { display:block; margin-top: 12px; }
    textarea { width: 100%; height: 60px; }
    button { margin-top: 6px; }
    #log { margin-top: 16px; background:#f5f5f5; padding:8px; height:200px; overflow:auto; font-size:12px; white-space:pre-wrap; }
    .row { margin-top: 8px; }
  </style>
</head>
<body>
  <h1>Shadow Salesforce Chat PoC</h1>
  <div class="row">
    <button id="startBtn">1) Start Chat</button>
    <button id="joinBotBtn" disabled>2) Join Bot</button>
    <span style="margin-left:8px;">Chat ID: <strong id="chatId">(none)</strong></span>
  </div>

  <label>Customer message</label>
  <textarea id="custText">customer says hi</textarea>
  <button id="sendCust" disabled>Send as Customer</button>

  <label>Agent/Bot message</label>
  <textarea id="agentText">shadow bot replies</textarea>
  <button id="sendAgent" disabled>Send as Agent/Bot</button>

  <pre id="log"></pre>

  <script>
    const apiUrl = "https://wqvijn16wg.execute-api.us-east-1.amazonaws.com/Prod/sf-chat-events";
    let currentChatId = null;
    let ws = null;

    const logEl = document.getElementById("log");
    function log(msg) {
      const ts = new Date().toISOString();
      logEl.textContent += "[" + ts + "] " + msg + "\\n";
      logEl.scrollTop = logEl.scrollHeight;
    }

    const startBtn = document.getElementById("startBtn");
    const joinBotBtn = document.getElementById("joinBotBtn");
    const sendCustBtn = document.getElementById("sendCust");
    const sendAgentBtn = document.getElementById("sendAgent");
    const chatIdEl = document.getElementById("chatId");

    // 1) Start Chat: session_start only (no bot join here)
    startBtn.onclick = async () => {
      try {
        log("Calling session_start...");
        const resp = await fetch(apiUrl, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ eventType: "session_start" })
        });
        const data = await resp.json();
        if (!resp.ok || !data.ok) {
          log("session_start failed: " + JSON.stringify(data));
          return;
        }
        currentChatId = data.sfChatId;
        chatIdEl.textContent = currentChatId;
        log("session_start OK. sfChatId=" + currentChatId);

        const wsUrl = data.startInfo.wsUrl;
        if (!wsUrl) {
          log("No wsUrl in response");
          return;
        }

        ws = new WebSocket(wsUrl);
        ws.onopen = () => {
          log("WS OPEN");
          ws.send(JSON.stringify({
            topic: "aws/subscribe",
            content: { topics: ["aws/chat"] }
          }));
          joinBotBtn.disabled = false;
          sendCustBtn.disabled = false;
          sendAgentBtn.disabled = false;
        };
        ws.onmessage = (evt) => {
          try {
            const obj = JSON.parse(evt.data);
            log("WS MSG: " + JSON.stringify(obj));
          } catch (e) {
            log("WS MSG (raw): " + evt.data);
          }
        };
        ws.onerror = (e) => log("WS ERROR: " + e);
        ws.onclose = (e) => log("WS CLOSED code=" + e.code + " reason=" + e.reason);
      } catch (e) {
        console.error(e);
        log("Error in session_start: " + e);
      }
    };

    // 2) Join Bot: separate API call
    joinBotBtn.onclick = async () => {
      if (!currentChatId) {
        log("No chat started yet");
        return;
      }
      try {
        log("Calling bot_join...");
        const resp = await fetch(apiUrl, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            eventType: "bot_join",
            sfChatId: currentChatId
          })
        });
        const data = await resp.json();
        if (!resp.ok || !data.ok) {
          log("bot_join failed: " + JSON.stringify(data));
        } else {
          log("bot_join OK");
        }
      } catch (e) {
        console.error(e);
        log("Error in bot_join: " + e);
      }
    };

    async function sendEvent(eventType, text) {
      if (!currentChatId) {
        log("No chat started yet");
        return;
      }
      try {
        const resp = await fetch(apiUrl, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            sfChatId: currentChatId,
            eventType,
            text
          })
        });
        const data = await resp.json();
        if (!resp.ok || !data.ok) {
          log(eventType + " failed: " + JSON.stringify(data));
        } else {
          log(eventType + " OK");
        }
      } catch (e) {
        console.error(e);
        log("Error sending " + eventType + ": " + e);
      }
    }

    sendCustBtn.onclick = () => {
      const text = document.getElementById("custText").value;
      sendEvent("customer_message", text);
    };

    sendAgentBtn.onclick = () => {
      const text = document.getElementById("agentText").value;
      sendEvent("agent_message", text);
    };
  </script>
</body>
</html>`;


/**
 * SESSION START HANDLER
 *
 * 1) StartChatContact (creates CUSTOMER participant)
 * 2) StartContactStreaming (SNS) - if CHAT_STREAMING_SNS_ARN set
 * 3) CreateParticipant as CUSTOM_BOT
 * 4) CreateParticipantConnection for BOTH participants (get ConnectionTokens)
 * 5) Store tokens in DynamoDB
 */
async function handleSessionStart(sfChatId, payload = {}) {
  console.log("handleSessionStart", sfChatId);
  console.log("Using InstanceId:", CONNECT_INSTANCE_ID);
  console.log("Using ContactFlowId:", SHADOW_FLOW_ID);
  console.log("Using TableName:", TABLE_NAME);

  if (!TABLE_NAME || !CONNECT_INSTANCE_ID || !SHADOW_FLOW_ID) {
    throw new Error(
      "Missing required env vars: TABLE_NAME, CONNECT_INSTANCE_ID, SHADOW_FLOW_ID"
    );
  }

  // 1) Start chat (customer participant)
  const startParams = {
    InstanceId: CONNECT_INSTANCE_ID,
    ContactFlowId: SHADOW_FLOW_ID,
    Attributes: { sfChatId, source: "SalesforceChat" },
    ParticipantDetails: { DisplayName: "SF-Customer" },
    SupportedMessagingContentTypes: ["text/plain"],
  };

  const startResp = await connect.send(
    new StartChatContactCommand(startParams)
  );
  console.log("StartChatContact response:", JSON.stringify(startResp, null, 2));

  let botParticipantToken;   // <-- add this

  const {
    ContactId: contactId,
    ParticipantToken: customerParticipantToken,
  } = startResp;

  if (!contactId || !customerParticipantToken) {
    throw new Error("StartChatContact did not return ContactId/ParticipantToken");
  }

  // 2) Enable streaming (only if SNS ARN is set)
  if (CHAT_STREAMING_SNS_ARN) {
    const streamResp = await connect.send(
      new StartContactStreamingCommand({
        InstanceId: CONNECT_INSTANCE_ID,
        ContactId: contactId,
        ChatStreamingConfiguration: {
          StreamingEndpointArn: CHAT_STREAMING_SNS_ARN,
        },
      })
    );
    console.log(
      "StartContactStreaming response:",
      JSON.stringify(streamResp, null, 2)
    );
  }

  // 4) Create CUSTOMER connection (WS + creds)
  const customerConnResp = await connectParticipant.send(
    new CreateParticipantConnectionCommand({
      Type: ["WEBSOCKET", "CONNECTION_CREDENTIALS"],
      ParticipantToken: customerParticipantToken,
    })
  );

  const wsUrl = customerConnResp?.Websocket?.Url;
  const customerConnectionToken =
    customerConnResp?.ConnectionCredentials?.ConnectionToken;

  // ✅ ADD THESE:
  const expiry = customerConnResp?.ConnectionCredentials?.Expiry;
  console.log("Customer WS Expiry:", expiry);

  if (!wsUrl || !customerConnectionToken) {
    throw new Error("Customer connection missing wsUrl or ConnectionToken");
  }

  // Store a “PENDING_BOT” row so bot_join can pick it up later
  const putParams = {
    TableName: TABLE_NAME,
    Item: {
      sfChatId: { S: sfChatId },
      connectContactId: { S: contactId },

      customerParticipantToken: { S: customerParticipantToken },
      customerConnectionToken: { S: customerConnectionToken },

      state: { S: "PENDING_BOT" },
      createdAt: { S: new Date().toISOString() },
    },
  };

  await ddb.putItem(putParams).promise();

  // Return WS info to the real client (Salesforce/browser)
  return {
    contactId,
    customerParticipantToken,
    customerConnectionToken,
    wsUrl,
    connectionExpiry: expiry,   // ✅ ADD THIS
  };

}

async function handleBotJoin(sfChatId) {
  // Load the session from DDB
  const getResp = await ddb.getItem({
    TableName: TABLE_NAME,
    Key: { sfChatId: { S: sfChatId } },
  }).promise();

  const item = getResp.Item;
  if (!item) throw new Error("Unknown sfChatId");

  const contactId = item.connectContactId?.S;
  if (!contactId) throw new Error("Missing connectContactId in DDB");

  console.log("bot_join using contactId:", contactId);
  console.log("bot_join at:", new Date().toISOString());

  // Add BOT participant (CUSTOM_BOT)
  //const botCreateResp = await connect.send(
  //  new CreateParticipantCommand({
  //    InstanceId: CONNECT_INSTANCE_ID,
  //    ContactId: contactId,
  //    ParticipantDetails: {
  //      DisplayName: "ShadowBot",
  //      ParticipantRole: "CUSTOM_BOT",
  //    },
  //  })
  //);

  const sleep = ms => new Promise(r => setTimeout(r, ms));

  const createParams = {
    InstanceId: CONNECT_INSTANCE_ID,
    ContactId: contactId,
    ParticipantDetails: {
      DisplayName: "ShadowBot",
      ParticipantRole: "CUSTOM_BOT",
//      ParticipantRole: "CUSTOM_BOT",
    },
  };

  let botCreateResp;
  for (let attempt = 1; attempt <= 5; attempt++) {
    try {
      botCreateResp = await connect.send(
        new CreateParticipantCommand(createParams)
      );
      break;
    } catch (e) {
      console.log(`CreateParticipant attempt ${attempt} failed:`, e.name);
      if (attempt === 5) throw e;
      await new Promise(r => setTimeout(r, 1500));
    }
  }

  const botParticipantToken =
    botCreateResp?.ParticipantCredentials?.ParticipantToken;

  if (!botParticipantToken) {
    throw new Error("CreateParticipant did not return bot ParticipantToken");
  }

  // Create BOT connection (creds only, mark as connected)
  const botConnResp = await connectParticipant.send(
    new CreateParticipantConnectionCommand({
      ParticipantToken: botParticipantToken,
      Type: ["CONNECTION_CREDENTIALS"],
      ConnectParticipant: true,
    })
  );

  const botConnectionToken =
    botConnResp?.ConnectionCredentials?.ConnectionToken;

  if (!botConnectionToken) {
    throw new Error("Bot connection missing ConnectionToken");
  }

  // Update the row with bot tokens
  await ddb.updateItem({
    TableName: TABLE_NAME,
    Key: { sfChatId: { S: sfChatId } },
    UpdateExpression: "SET botParticipantToken=:bpt, botConnectionToken=:bct, #s=:open",
    ExpressionAttributeNames: { "#s": "state" },
    ExpressionAttributeValues: {
      ":bpt": { S: botParticipantToken },
      ":bct": { S: botConnectionToken },
      ":open": { S: "OPEN" },
    },
  }).promise();

  return { botParticipantToken, botConnectionToken };
}

/**
 * MESSAGE HANDLER
 *
 * direction:
 *  - "customer": send on customer leg
 *  - "agent":    send on bot/custom participant leg
 */
async function handleMessage(sfChatId, direction, payload) {
  console.log("handleMessage", { sfChatId, direction, payload });

  const text = payload.text || payload.message || payload.content;
  if (!text) throw new Error("Missing message text in payload");

  const getResp = await ddb
    .getItem({
      TableName: TABLE_NAME,
      Key: { sfChatId: { S: sfChatId } },
    })
    .promise();

  const item = getResp.Item;
  if (!item) throw new Error("Unknown sfChatId");

  // Use *connection* tokens only
  const connectionToken =
    direction === "customer"
      ? item.customerConnectionToken?.S
      : item.botConnectionToken?.S;

  if (!connectionToken) {
    throw new Error(`Missing ${direction} ConnectionToken`);
  }

  await connectParticipant.send(
    new SendMessageCommand({
      ConnectionToken: connectionToken,
      ContentType: "text/plain",
      Content: text,
    })
  );

  console.log(`Sent ${direction} message for sfChatId ${sfChatId}:`, text);
}


/**
 * LAMBDA HANDLER (TOP LEVEL EXPORT)
 */
exports.handler = async (event) => {
  console.log("Incoming event:", JSON.stringify(event, null, 2));

  // Serve the demo HTML on GET /shadow-chat-demo
  if (event.httpMethod === "GET") {
    return {
      statusCode: 200,
      headers: {
        "Content-Type": "text/html",
      },
      body: DEMO_HTML,
    };
  }

  // Handle CORS preflight
  if (event.httpMethod === "OPTIONS") {
    return {
      statusCode: 200,
      headers: {
        "Access-Control-Allow-Origin": process.env.CORS_ORIGIN || "*",
        "Access-Control-Allow-Methods": "OPTIONS,POST",
        "Access-Control-Allow-Headers": "Content-Type,Authorization",
      },
      body: "",
    };
  }

  // JSON API for POST /sf-chat-events
  try {
    const body = event.body ? JSON.parse(event.body) : {};
    let { sfChatId, eventType } = body;

    if (!eventType) {
      return jsonResponse(400, { error: "eventType is required" });
    }

    switch (eventType) {
      case "demo_start": {
        // Behave just like session_start, but keep the name if you're already calling it
        if (!sfChatId) {
          sfChatId = `CHAT-UI-${Math.floor(Date.now() / 1000)}`;
        }
        const startInfo = await handleSessionStart(sfChatId, body);
        return jsonResponse(200, { ok: true, sfChatId, startInfo });
      }

      case "session_start": {
        if (!sfChatId) {
          sfChatId = `CHAT-UI-${Math.floor(Date.now() / 1000)}`;
        }
        const startInfo = await handleSessionStart(sfChatId, body);
        return jsonResponse(200, { ok: true, sfChatId, startInfo });
      }

      case "bot_join": {
        if (!sfChatId) {
          return jsonResponse(400, {
            error: "sfChatId is required for bot_join",
          });
        }
        const botInfo = await handleBotJoin(sfChatId);
        return jsonResponse(200, { ok: true, botInfo });
      }

      case "customer_message": {
        if (!sfChatId) {
          return jsonResponse(400, {
            error: "sfChatId is required for customer_message",
          });
        }
        await handleMessage(sfChatId, "customer", body);
        return jsonResponse(200, { ok: true });
      }

      case "agent_message": {
        if (!sfChatId) {
          return jsonResponse(400, {
            error: "sfChatId is required for agent_message",
          });
        }
        await handleMessage(sfChatId, "agent", body);
        return jsonResponse(200, { ok: true });
      }

      default:
        return jsonResponse(400, { error: "Unknown eventType" });
    }
  } catch (err) {
    console.error("Handler error:", err);
    return jsonResponse(500, {
      error: "Internal error",
      details: process.env.DEBUG === "true" ? String(err) : "See logs",
    });
  }
};

