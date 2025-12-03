$API_BASE = "https://wqvijn16wg.execute-api.us-east-1.amazonaws.com/Prod"
$EVENTS_PATH = "/sf-chat-events"
$SF_CHAT_ID = "CHAT-TEST-" + [int][double]::Parse((Get-Date -UFormat %s))
$URL = $API_BASE + $EVENTS_PATH

Write-Host "session_start for $SF_CHAT_ID"

$body = @{
  sfChatId = $SF_CHAT_ID
  eventType = "session_start"
} | ConvertTo-Json

Invoke-RestMethod -Method Post -Uri $URL -Body $body -ContentType "application/json"
