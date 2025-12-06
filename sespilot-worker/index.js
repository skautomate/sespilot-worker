// index.js - The Bulletproof Worker
require('dotenv').config();
const { Consumer } = require('sqs-consumer');
const { SQSClient } = require('@aws-sdk/client-sqs');
const { createClient } = require('@supabase/supabase-js');
const axios = require('axios');

// --- CONFIGURATION ---
const QUEUE_URL = 'https://sqs.ap-south-1.amazonaws.com/090757897010/sespilot-production-queue';
const EDGE_URL = 'https://wboaiyklqsjjcomcuqdd.supabase.co/functions/v1';

// 1. Initialize Services
const supabase = createClient(
  process.env.SUPABASE_URL, 
  process.env.SUPABASE_SERVICE_ROLE_KEY,
  { auth: { persistSession: false } }
);

const sqsClient = new SQSClient({
  region: process.env.AWS_REGION || 'ap-south-1',
  credentials: {
    accessKeyId: process.env.AWS_ACCESS_KEY_ID,
    secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY
  }
});

console.log("🚀 SESPilot Worker Starting...");

// 2. The Worker Application
const app = Consumer.create({
  queueUrl: QUEUE_URL,
  sqs: sqsClient,
  // SPEED SETTINGS:
  batchSize: 10, // Grabs 10 at a time (Max efficient)
  visibilityTimeout: 300, // 5 Minutes safety window
  waitTimeSeconds: 20, // Long polling (saves money)
  
  // THE JOB (Runs for every email in the batch)
  handleMessage: async (message) => {
    try {
      // A. Parse the SQS Message
      let body = {};
      if (message.Body) {
        try { body = JSON.parse(message.Body); } catch(e) {}
      }

      // Robust Sender Parsing (Matches your logic)
      const sName = body.campaignDetails?.sender?.name || "";
      const sEmail = body.final_source || body.source || body.campaignDetails?.sender?.email;
      const finalSource = sName && !sEmail.includes('<') ? `"${sName}" <${sEmail}>` : sEmail;
      const replyTo = body.reply_to_address || body.reply_to || body.campaignDetails?.sender?.reply_to;

      // IDs
      const campaignId = body.customHeaders?.['X-Campaign-ID'] || body.campaignId;
      const recipient = body.recipient?.email || body.recipient;
      const userId = body.user_id || body.userId;

      if (!campaignId || !recipient) {
        // Skip bad data, let SQS delete it
        return; 
      }

      // B. THE GATEKEEPER (Idempotency Check)
      // Try to delete the row first. If it's gone, we stop.
      const { data: ticket } = await supabase
        .from('campaign_queue')
        .delete()
        .match({ campaign_id: campaignId, recipient_email: recipient })
        .select('id')
        .maybeSingle();

      if (!ticket) {
        console.log(`⏩ Duplicate skipped: ${recipient}`);
        return; // Message deleted from SQS, no email sent.
      }

      // C. SEND EMAIL (Call your Edge Function)
      // We use the Edge Function because it handles encryption/templates securely
      const sendPayload = {
        user_id: userId,
        recipient: recipient,
        recipient_data: body.recipient_data || {},
        subject: body.subject || body.campaignDetails?.subject,
        preheader: body.preheader || body.campaignDetails?.preheader,
        source: finalSource,
        reply_to: replyTo,
        html_content_url: body.html_content_url,
        configurationSetName: body.config_set || body.configurationSetName,
        customHeaders: body.customHeaders || {}
      };

      const { data: sendRes } = await axios.post(`${EDGE_URL}/send-email-ses`, sendPayload, {
        headers: { 
          'Authorization': `Bearer ${process.env.SUPABASE_SERVICE_ROLE_KEY}`,
          'Content-Type': 'application/json'
        }
      });

      if (sendRes?.error) throw new Error(sendRes.error);

      // D. LOG SUCCESS
      await axios.post(`${EDGE_URL}/log-sent-email`, {
        message_id: sendRes.MessageId,
        campaign_id: campaignId,
        user_id: userId,
        recipient_email: recipient
      }, { 
        headers: { 'Authorization': `Bearer ${process.env.SUPABASE_SERVICE_ROLE_KEY}` } 
      });

      console.log(`✅ Sent: ${recipient}`);

    } catch (err) {
      console.error(`❌ Error: ${err.message}`);
      // If we throw, SQS keeps the message and retries later
      throw err; 
    }
  }
});

// 3. Error Handling
app.on('error', (err) => console.error(err.message));
app.on('processing_error', (err) => console.error(err.message));
app.on('timeout_error', (err) => console.error(err.message));

// 4. Start
app.start();