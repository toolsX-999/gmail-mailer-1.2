require("dotenv").config();
const express = require("express");
const nodemailer = require("nodemailer");
const bodyParser = require("body-parser");
const path = require("path");
const fs = require("fs").promises;
const { v4: uuidv4 } = require("uuid");
const validator = require("validator");
const multer = require("multer");
const csv = require("csv-parser");
const { createReadStream } = require("fs");
const rateLimit = require("express-rate-limit");

const app = express();

// Constants
const DEFAULT_MAX_PER_HOUR = 0; // Disable auto pauses by default; rely on per-email delay
const MAX_PER_HOUR = parseInt(process.env.MAX_PER_HOUR || DEFAULT_MAX_PER_HOUR, 10);
const ENFORCE_BATCH_LIMIT = Number.isFinite(MAX_PER_HOUR) && MAX_PER_HOUR > 0;
// const PAUSE_MS = 60 * 60 * 1000; // 1 hour
const PAUSE_MS = 5 * 60 * 1000; // 5 minutes
const BATCH_PAUSE_MS = parseInt(process.env.BATCH_PAUSE_MS || PAUSE_MS, 10);
const RATE_LIMIT_BACKOFF_MS = parseInt(process.env.RATE_LIMIT_BACKOFF_MS || (60 * 60 * 1000), 10);
const COOLDOWN_UPDATE_INTERVAL = 30 * 1000; // broadcast heartbeat every 30s during pauses
const EMAIL_DELAY_MS = parseInt(process.env.EMAIL_DELAY_MS || 5000, 10); // 5s per email by default
const EMAILS_PER_ACCOUNT = 490; // Safe limit per Gmail account
const ACCOUNT_COOLDOWN_MS = 60 * 60 * 1000; // 1 hour cooldown when account hits rate limit
const SENT_HISTORY_FILE = path.join(__dirname, "sent_history.json");
const UPLOADS_DIR = path.join(__dirname, "uploads");
const SESSION_TIMEOUT = 24 * 60 * 60 * 1000; // 24 hours

// Create uploads directory if it doesn't exist
(async () => {
  try {
    await fs.mkdir(UPLOADS_DIR, { recursive: true });
  } catch (err) {
    console.error("Error creating uploads directory:", err);
  }
})();

// Configure multer for file uploads
const storage = multer.diskStorage({
  destination: (req, file, cb) => {
    cb(null, UPLOADS_DIR);
  },
  filename: (req, file, cb) => {
    const uniqueName = `${Date.now()}-${uuidv4()}${path.extname(file.originalname)}`;
    cb(null, uniqueName);
  },
});

const upload = multer({
  storage,
  limits: {
    fileSize: 25 * 1024 * 1024, // 25MB limit total
    files: 11, // CSV + 10 attachments max
  },
  fileFilter: (req, file, cb) => {
    // CSV upload for email list
    if (file.fieldname === 'csvFile') {
      const csvMimes = ["text/csv", "application/vnd.ms-excel", "text/plain"];
      if (csvMimes.includes(file.mimetype)) {
        cb(null, true);
      } else {
        cb(new Error(`CSV file must be .csv format`), false);
      }
      return;
    }
    
    // Attachment files
    if (file.fieldname === 'attachments') {
      const allowedMimes = [
        "application/pdf",
        "image/jpeg",
        "image/png",
        "image/gif",
        "application/msword",
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        "application/vnd.ms-excel",
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        "application/zip",
        "text/plain",
      ];
      
      if (allowedMimes.includes(file.mimetype)) {
        cb(null, true);
      } else {
        cb(new Error(`File type ${file.mimetype} not allowed for attachments`), false);
      }
      return;
    }
    
    cb(new Error(`Unknown file field: ${file.fieldname}`), false);
  },
});

// Rate limiting for production stability
const limiter = rateLimit({
  windowMs: 15 * 60 * 1000, // 15 minutes
  max: 100, // limit each IP to 100 requests per windowMs
  message: "Too many requests from this IP, please try again later.",
  skip: (req) => req.path.startsWith("/poll") || req.path === "/health",
});

// Middleware
app.use(limiter);
app.use(bodyParser.urlencoded({ extended: true, limit: "50mb" }));
app.use(bodyParser.json({ limit: "50mb" }));
app.set("view engine", "ejs");
app.set("views", path.join(__dirname, "views"));
app.use('/uploads', express.static(UPLOADS_DIR));

// Campaign state + message buffer for polling updates
let activeCampaigns = new Map();
const campaignMessages = new Map(); // Store messages for polling

function broadcast(data) {
  // Store message for polling (shared hosting compatible)
  const sessionId = data.sessionId || 'global';
  if (!campaignMessages.has(sessionId)) {
    campaignMessages.set(sessionId, []);
  }
  
  const messages = campaignMessages.get(sessionId);
  messages.push({ ...data, timestamp: Date.now() });
  
  // Keep only last 100 messages per session to prevent memory issues
  if (messages.length > 100) {
    messages.shift();
  }
}

function sleep(ms) {
  if (!ms || ms <= 0) return Promise.resolve();
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function formatDuration(ms) {
  const totalSeconds = Math.max(1, Math.ceil(ms / 1000));
  const hours = Math.floor(totalSeconds / 3600);
  const minutes = Math.floor((totalSeconds % 3600) / 60);
  const seconds = totalSeconds % 60;
  const parts = [];

  if (hours) parts.push(`${hours}h`);
  if (minutes) parts.push(`${minutes}m`);
  if (!hours && !minutes) parts.push(`${seconds}s`);

  return parts.join(" ") || "1s";
}

async function pauseWithCountdown({ sessionId, reason, durationMs, remainingCount, initialType = "paused" }) {
  if (!durationMs || durationMs <= 0) return;

  const campaign = activeCampaigns.get(sessionId);
  if (!campaign || !campaign.active) return;

  const basePayload = typeof remainingCount === "number" ? { remaining: remainingCount } : {};
  broadcast({
    ...basePayload,
    type: initialType,
    message: `${reason} Pausing for ${formatDuration(durationMs)}...`,
    sessionId,
  });

  const endTime = Date.now() + durationMs;

  while (Date.now() < endTime) {
    if (!campaign.active) return;
    const remainingMs = endTime - Date.now();
    const sleepTime = Math.min(COOLDOWN_UPDATE_INTERVAL, remainingMs);
    await sleep(sleepTime);
    if (!campaign.active) return;

    const stillRemaining = endTime - Date.now();
    if (stillRemaining > 0) {
      broadcast({
        ...basePayload,
        type: "info",
        message: `${reason} Resuming in ${formatDuration(stillRemaining)}...`,
        sessionId,
      });
    }
  }

  broadcast({
    ...basePayload,
    type: "resumed",
    message: "Resuming email sending...",
    sessionId,
  });
}

function isRateLimitError(err) {
  if (!err) return false;
  const message = `${err.message || ""} ${err.response || ""}`.toLowerCase();
  const markers = [
    "4.7.0",
    "rate limit",
    "user rate limit exceeded",
    "daily user sending quota exceeded",
    "daily sending quota exceeded",
    "sending limit",
    "550-5.4.5", // Daily sending quota exceeded
    "550",
    "recipient rate limit",
    "message rate limit",
    "too many login attempts",
    "please try again later",
    "try again in",
  ];
  return markers.some((marker) => message.includes(marker));
}

// Load sent history
async function loadSentHistory() {
  try {
    const data = await fs.readFile(SENT_HISTORY_FILE, "utf8");
    return JSON.parse(data);
  } catch (err) {
    return {}; // Return empty object if file doesn't exist
  }
}

// Save sent history
async function saveSentHistory(history) {
  try {
    await fs.writeFile(SENT_HISTORY_FILE, JSON.stringify(history, null, 2));
  } catch (err) {
    console.error("Error saving sent history:", err);
  }
}

// Clean old session data (older than 24 hours)
async function cleanOldSessions() {
  try {
    const history = await loadSentHistory();
    const now = Date.now();
    const cleaned = {};
    
    for (const [sessionId, data] of Object.entries(history)) {
      if (now - data.timestamp < SESSION_TIMEOUT) {
        cleaned[sessionId] = data;
      }
    }
    
    await saveSentHistory(cleaned);
  } catch (err) {
    console.error("Error cleaning old sessions:", err);
  }
}

// Clean old sessions on startup and every hour
cleanOldSessions();
setInterval(cleanOldSessions, 60 * 60 * 1000);

// Email validation with detailed error messages
function validateEmail(email) {
  if (!email || typeof email !== "string") {
    return { valid: false, error: "Email is empty" };
  }
  
  const trimmed = email.trim();
  
  if (!trimmed) {
    return { valid: false, error: "Email is empty" };
  }
  
  if (!validator.isEmail(trimmed)) {
    return { valid: false, error: `Invalid email format: ${trimmed}` };
  }
  
  return { valid: true, email: trimmed };
}

// Parse CSV file and extract emails
// Handles both formats:
// 1. Comma-separated: email1, email2, email3
// 2. Newline-separated: email1\nemail2\nemail3
async function parseCSVFile(filePath) {
  return new Promise((resolve, reject) => {
    const emails = [];
    const errors = [];
    
    createReadStream(filePath)
      .pipe(csv())
      .on("data", (row) => {
        // Try to find email in any column
        const values = Object.values(row);
        for (const value of values) {
          if (value && typeof value === "string") {
            // Handle case where multiple emails are comma-separated in one cell
            const parts = value.split(/[,;]/).map(p => p.trim()).filter(p => p);
            
            for (const part of parts) {
              const validation = validateEmail(part);
              if (validation.valid) {
                emails.push(validation.email);
              } else if (part.trim()) {
                errors.push(validation.error);
              }
            }
          }
        }
      })
      .on("end", () => {
        resolve({ emails, errors });
      })
      .on("error", (err) => {
        reject(err);
      });
  });
}

// Parse comma-separated or line-separated emails
function parseEmailList(emailString) {
  if (!emailString) return { emails: [], errors: [] };
  
  const emails = [];
  const errors = [];
  
  // Split by comma, semicolon, newline, or space
  const parts = emailString.split(/[,;\n\s]+/);
  
  for (const part of parts) {
    const validation = validateEmail(part);
    if (validation.valid) {
      emails.push(validation.email);
    } else if (part.trim()) {
      errors.push(validation.error);
    }
  }
  
  return { emails, errors };
}

// Create transporter with timeout settings
function createTransporter(user, pass) {
  return nodemailer.createTransport({
    service: "gmail",
    auth: { user, pass },
    pool: true,
    maxConnections: 5,
    maxMessages: 100,
    rateDelta: 1000, // 1 second between messages
    rateLimit: 5, // 5 messages per rateDelta
    connectionTimeout: 60000, // 60 seconds
    greetingTimeout: 30000,
    socketTimeout: 60000,
  });
}

app.get("/", (req, res) => res.render("index"));

// Polling endpoint for shared hosting (replaces SSE)
app.get("/poll/:sessionId", (req, res) => {
  const sessionId = req.params.sessionId;
  const lastTimestamp = parseInt(req.query.since) || 0;
  const campaign = activeCampaigns.get(sessionId);
  
  // Get new messages since last poll
  const messages = campaignMessages.get(sessionId) || [];
  const newMessages = messages.filter(msg => msg.timestamp > lastTimestamp);
  
  res.json({
    active: campaign ? campaign.active : false,
    sent: campaign ? campaign.sent : 0,
    failed: campaign ? campaign.failed : 0,
    total: campaign ? campaign.total : 0,
    progress: campaign ? `${campaign.sent}/${campaign.total}` : "0/0",
    messages: newMessages,
    timestamp: Date.now()
  });
});

// Handle file uploads and email sending
app.post("/send", upload.fields([
  { name: "csvFile", maxCount: 1 },
  { name: "attachments", maxCount: 10 }
]), async (req, res) => {
  const sessionId = uuidv4();
  
  try {
    const {
      emails: emailsText,
      subject,
      message,
      senderName,
      replyTo,
    } = req.body;

    // Collect sender accounts
    const accounts = [];
    for (let i = 1; i <= 5; i++) {
      const email = req.body[`gmail${i}`];
      const password = req.body[`pass${i}`];
      if (email && password) {
        const validation = validateEmail(email);
        if (validation.valid) {
          accounts.push({ email: validation.email, password });
        } else {
          broadcast({ 
            type: "error", 
            message: `Invalid sender email for account ${i}: ${validation.error}` 
          });
          return res.status(400).json({ 
            success: false, 
            error: `Invalid sender email for account ${i}: ${validation.error}` 
          });
        }
      }
    }

    if (accounts.length === 0) {
      const errorMsg = "Please provide at least one valid Gmail account with app password";
      broadcast({ type: "error", message: errorMsg });
      return res.status(400).json({ success: false, error: errorMsg });
    }

    // Calculate email limit based on number of accounts
    const maxEmails = EMAILS_PER_ACCOUNT * accounts.length;

    // Collect emails from various sources
    let allEmails = [];
    let allErrors = [];
    const hasCSVFile = req.files && req.files.csvFile && req.files.csvFile[0];
    const hasEmailText = emailsText && emailsText.trim();

    // Prevent both paste and upload simultaneously
    if (hasCSVFile && hasEmailText) {
      // Clean up uploaded CSV file
      await fs.unlink(req.files.csvFile[0].path).catch(() => {});
      const errorMsg = "Please use either pasted emails OR CSV upload, not both at the same time.";
      broadcast({ type: "error", message: errorMsg });
      return res.status(400).json({ success: false, error: errorMsg });
    }

    // 1. Parse CSV file if uploaded
    if (hasCSVFile) {
      try {
        const csvResult = await parseCSVFile(req.files.csvFile[0].path);
        allEmails.push(...csvResult.emails);
        allErrors.push(...csvResult.errors);
        
        // Delete CSV file after parsing
        await fs.unlink(req.files.csvFile[0].path).catch(() => {});
      } catch (err) {
        const errorMsg = `Error parsing CSV file: ${err.message}`;
        broadcast({ type: "error", message: errorMsg });
        return res.status(400).json({ success: false, error: errorMsg });
      }
    }

    // 2. Parse text emails (comma/line separated)
    if (hasEmailText) {
      const textResult = parseEmailList(emailsText);
      allEmails.push(...textResult.emails);
      allErrors.push(...textResult.errors);
    }

    // Remove duplicates
    allEmails = [...new Set(allEmails)];

    // Validate email count
    if (allEmails.length === 0) {
      const errorMsg = allErrors.length > 0 
        ? `No valid emails found. Errors: ${allErrors.slice(0, 5).join(", ")}${allErrors.length > 5 ? "..." : ""}`
        : "Please provide at least one valid email address";
      broadcast({ type: "error", message: errorMsg });
      return res.status(400).json({ success: false, error: errorMsg });
    }

    if (allEmails.length > maxEmails) {
      const errorMsg = `Email limit exceeded. You can send to ${maxEmails} emails with ${accounts.length} account(s). You provided ${allEmails.length} emails.`;
      broadcast({ type: "error", message: errorMsg });
      return res.status(400).json({ success: false, error: errorMsg });
    }

    // Handle attachments with size validation
    const attachments = [];
    let totalAttachmentSize = 0;
    
    if (req.files && req.files.attachments) {
      for (const file of req.files.attachments) {
        totalAttachmentSize += file.size;
        attachments.push({
          filename: file.originalname,
          path: file.path,
        });
      }
      
      // Validate total attachment size (25MB Gmail limit)
      const maxSize = 25 * 1024 * 1024; // 25MB
      if (totalAttachmentSize > maxSize) {
        // Clean up uploaded files
        for (const file of req.files.attachments) {
          await fs.unlink(file.path).catch(() => {});
        }
        const errorMsg = `Total attachment size (${(totalAttachmentSize / 1024 / 1024).toFixed(2)}MB) exceeds Gmail's 25MB limit`;
        broadcast({ type: "error", message: errorMsg });
        return res.status(400).json({ success: false, error: errorMsg });
      }
    }

    // Load sent history
    const sentHistory = await loadSentHistory();
    if (!sentHistory[sessionId]) {
      sentHistory[sessionId] = {
        timestamp: Date.now(),
        sent: [],
        failed: [],
      };
    }

    // Filter out already sent emails for this session
    const alreadySent = new Set(sentHistory[sessionId].sent);
    const emailsToSend = allEmails.filter((email) => !alreadySent.has(email));

    if (emailsToSend.length === 0) {
      broadcast({ 
        type: "info", 
        message: "All emails in this batch have already been sent in this session." 
      });
      return res.json({ 
        success: true, 
        message: "All emails already sent",
        sessionId 
      });
    }

    // Broadcast initial status
    broadcast({
      type: "started",
      message: `Starting campaign: ${emailsToSend.length} emails to send with ${accounts.length} account(s)`,
      total: emailsToSend.length,
      sessionId,
    });

    if (allErrors.length > 0) {
      broadcast({
        type: "warning",
        message: `${allErrors.length} invalid email(s) skipped: ${allErrors.slice(0, 3).join(", ")}${allErrors.length > 3 ? "..." : ""}`,
      });
    }

    // Store campaign state
    activeCampaigns.set(sessionId, {
      total: emailsToSend.length,
      sent: 0,
      failed: 0,
      active: true,
      paused: false,
    });

    // Send response immediately to prevent timeout
    res.json({ 
      success: true, 
      message: "Campaign started",
      sessionId,
      totalEmails: emailsToSend.length,
      accounts: accounts.length,
    });

    // Process emails asynchronously
    processEmailCampaign(
      sessionId,
      emailsToSend,
      accounts,
      subject,
      message,
      senderName,
      replyTo,
      attachments
    ).catch((err) => {
      console.error("Campaign error:", err);
      broadcast({ 
        type: "error", 
        message: `Campaign error: ${err.message}` 
      });
    });

  } catch (err) {
    console.error("Send endpoint error:", err);
    broadcast({ 
      type: "error", 
      message: `Server error: ${err.message}` 
    });
    res.status(500).json({ 
      success: false, 
      error: err.message 
    });
  }
});

// Stop an active campaign
app.post("/stop/:sessionId", (req, res) => {
  const sessionId = req.params.sessionId;
  const campaign = activeCampaigns.get(sessionId);

  if (!campaign || !campaign.active) {
    return res.status(404).json({ success: false, error: "Session not active" });
  }

  campaign.active = false;
  broadcast({ type: "cancelled", message: "Campaign stopped by user", sessionId });

  return res.json({ success: true, message: "Campaign stopped" });
});

// Pause an active campaign
app.post("/pause/:sessionId", (req, res) => {
  const sessionId = req.params.sessionId;
  const campaign = activeCampaigns.get(sessionId);

  if (!campaign || !campaign.active) {
    return res.status(404).json({ success: false, error: "Session not active" });
  }

  if (campaign.paused) {
    return res.json({ success: true, message: "Campaign already paused" });
  }

  campaign.paused = true;
  broadcast({ type: "paused", message: "Campaign paused by user", sessionId });

  return res.json({ success: true, message: "Campaign paused" });
});

// Resume a paused campaign
app.post("/resume/:sessionId", (req, res) => {
  const sessionId = req.params.sessionId;
  const campaign = activeCampaigns.get(sessionId);

  if (!campaign || !campaign.active) {
    return res.status(404).json({ success: false, error: "Session not active" });
  }

  if (!campaign.paused) {
    return res.json({ success: true, message: "Campaign already running" });
  }

  campaign.paused = false;
  broadcast({ type: "resumed", message: "Campaign resumed by user", sessionId });

  return res.json({ success: true, message: "Campaign resumed" });
});

// Process email campaign asynchronously with round-robin rotation
async function processEmailCampaign(
  sessionId,
  emailList,
  accounts,
  subject,
  message,
  senderName,
  replyTo,
  attachments
) {
  const sentHistory = await loadSentHistory();
  if (!sentHistory[sessionId]) {
    sentHistory[sessionId] = {
      timestamp: Date.now(),
      sent: [],
      failed: [],
    };
  }

  // Track per-account statistics and cooldown status
  const accountStats = accounts.map((acc) => ({
    email: acc.email,
    password: acc.password,
    sentCount: 0,
    onCooldown: false,
    cooldownUntil: null,
    disabled: false,
  }));

  let sentThisHour = 0;
  let lastReset = Date.now();
  const campaign = activeCampaigns.get(sessionId);
  let currentAccountIndex = 0;
  let stoppedEarly = false;

  // Helper: Get next available account for round-robin rotation
  function getNextAvailableAccount() {
    const now = Date.now();
    
    // Clear expired cooldowns
    for (const stat of accountStats) {
      if (stat.onCooldown && stat.cooldownUntil && now >= stat.cooldownUntil) {
        stat.onCooldown = false;
        stat.cooldownUntil = null;
        broadcast({
          type: "info",
          message: `✅ ${stat.email} cooldown expired, back in rotation`,
          sessionId,
        });
      }
    }

    // Round-robin: Try each account starting from current index
    const startIndex = currentAccountIndex;
    for (let i = 0; i < accountStats.length; i++) {
      const index = (startIndex + i) % accountStats.length;
      const stat = accountStats[index];
      
      if (!stat.disabled && !stat.onCooldown && stat.sentCount < EMAILS_PER_ACCOUNT) {
        currentAccountIndex = (index + 1) % accountStats.length; // Move to next for next call
        return { account: stat, index };
      }
    }

    return null; // All accounts exhausted or on cooldown
  }

  try {
    for (let i = 0; i < emailList.length; i++) {
      // Check if campaign was cancelled
      if (!campaign || !campaign.active) {
        broadcast({ type: "cancelled", message: "Campaign cancelled by system", sessionId });
        stoppedEarly = true;
        break;
      }

      while (campaign.paused) {
        await sleep(1000);
        if (!campaign.active) {
          broadcast({ type: "cancelled", message: "Campaign cancelled by system", sessionId });
          stoppedEarly = true;
          return;
        }
      }

      const now = Date.now();
      
      // Reset hourly counter if an hour has passed
      if (ENFORCE_BATCH_LIMIT && (now - lastReset >= BATCH_PAUSE_MS)) {
        sentThisHour = 0;
        lastReset = now;
      }

      // Pause if hourly limit reached
      if (ENFORCE_BATCH_LIMIT && sentThisHour >= MAX_PER_HOUR) {
        await pauseWithCountdown({
          sessionId,
          reason: `Batch limit reached (${MAX_PER_HOUR}).`,
          durationMs: BATCH_PAUSE_MS,
          remainingCount: emailList.length - i,
        });
        sentThisHour = 0;
        lastReset = Date.now();
      }

      // Get next available account (round-robin)
      const accountData = getNextAvailableAccount();
      
      if (!accountData) {
        const allExhausted = accountStats.every(
          (stat) => stat.sentCount >= EMAILS_PER_ACCOUNT || stat.disabled
        );

        const message = allExhausted
          ? `⚠️ All ${accounts.length} accounts reached ${EMAILS_PER_ACCOUNT} limit or were disabled. Campaign stopped.`
          : `⚠️ No available accounts. Campaign stopped.`;

        broadcast({
          type: "warning",
          message,
          sessionId,
        });
        stoppedEarly = true;
        break;
      }

      const currentSender = accountData.account;
      const recipient = emailList[i];
      const MAX_RETRIES = 3;
      let retryCount = 0;
      let emailSent = false;
      let shouldSwitchAccount = false;

      while (!emailSent && retryCount < MAX_RETRIES) {
        const transporter = createTransporter(
          currentSender.email,
          currentSender.password
        );
        try {
          // Prepare mail options
          const mailOptions = {
            from: { 
              name: senderName || currentSender.email, 
              address: currentSender.email 
            },
            to: recipient,
            subject: subject || "No Subject",
            replyTo: replyTo || currentSender.email,
            html: message || "",
          };

          // Add attachments if any
          if (attachments && attachments.length > 0) {
            mailOptions.attachments = attachments;
          }

          // Send email with timeout (60 seconds)
          await Promise.race([
            transporter.sendMail(mailOptions),
            new Promise((_, reject) => 
              setTimeout(() => reject(new Error("Send timeout after 60s")), 60000)
            ),
          ]);

          // Email sent successfully
          emailSent = true;
          currentSender.sentCount++;

          // Update sent history
          sentHistory[sessionId].sent.push(recipient);
          await saveSentHistory(sentHistory);

          // Update campaign stats
          campaign.sent++;
          sentThisHour++;

          broadcast({
            type: "sent",
            email: recipient,
            from: currentSender.email,
            accountStats: `${currentSender.sentCount}/${EMAILS_PER_ACCOUNT}`,
            progress: `${campaign.sent}/${campaign.total}`,
            sessionId,
          });

          // Warn if account nearing limit
          if (currentSender.sentCount >= EMAILS_PER_ACCOUNT) {
            broadcast({
              type: "warning",
              message: `⚠️ ${currentSender.email} reached ${EMAILS_PER_ACCOUNT} limit, rotating to next account`,
              sessionId,
            });
          }

          // Controlled pacing between emails to keep Gmail happy
          await sleep(EMAIL_DELAY_MS);

        } catch (err) {
          if (isRateLimitError(err)) {
            console.warn(`Rate limit detected for ${currentSender.email}: ${err.message}`);

            // Disable account for rest of campaign
            currentSender.disabled = true;
            currentSender.onCooldown = false;
            currentSender.cooldownUntil = null;
            shouldSwitchAccount = true;

            broadcast({
              type: "warning",
              message: `🚫 ${currentSender.email} hit rate limit (${currentSender.sentCount} sent). Skipping this account.`,
              sessionId,
            });

            // Check for alternate account
            const alternateAccount = getNextAvailableAccount();
            if (alternateAccount) {
              broadcast({
                type: "info",
                message: `🔄 Switched to ${alternateAccount.account.email}`,
                sessionId,
              });
              break; // Exit retry loop to use new account
            }

            broadcast({
              type: "warning",
              message: "⚠️ No alternate accounts available. Campaign stopped.",
              sessionId,
            });
            return;
          }

          retryCount++;
          
          if (retryCount < MAX_RETRIES) {
            // Retry with exponential backoff
            const backoffTime = Math.min(1000 * Math.pow(2, retryCount), 10000);
            console.log(`Retry ${retryCount}/${MAX_RETRIES} for ${recipient} after ${backoffTime}ms...`);
            
            broadcast({
              type: "info",
              message: `🔄 Retrying ${recipient} (attempt ${retryCount + 1}/${MAX_RETRIES})`,
              sessionId,
            });
            
            await sleep(backoffTime);
          } else {
            // All retries exhausted
            console.error(`Failed to send to ${recipient} after ${MAX_RETRIES} attempts:`, err.message);
            
            // Update failed history
            sentHistory[sessionId].failed.push({
              email: recipient,
              error: `${err.message} (after ${MAX_RETRIES} retries)`,
              timestamp: Date.now(),
            });
            await saveSentHistory(sentHistory);

            campaign.failed++;

            broadcast({
              type: "failed",
              email: recipient,
              error: `${err.message} (${MAX_RETRIES} retries failed)`,
              from: currentSender.email,
              sessionId,
            });
          }
        } finally {
          transporter.close();
        }
      }

      // If account switched due to rate limit, retry current email
      if (shouldSwitchAccount && !emailSent) {
        i--; // Retry this email with next account
      }
    }

    if (!stoppedEarly) {
      // Campaign completed - show per-account stats
      const accountSummary = accountStats
        .map(stat => `${stat.email}: ${stat.sentCount} emails`)
        .join(" | ");

      broadcast({
        type: "completed",
        message: `✅ Campaign completed! Sent: ${campaign.sent}, Failed: ${campaign.failed}. Stats: ${accountSummary}`,
        sent: campaign.sent,
        failed: campaign.failed,
        total: campaign.total,
        sessionId,
      });
    }

  } catch (err) {
    console.error("Campaign processing error:", err);
    broadcast({
      type: "error",
      message: `Campaign error: ${err.message}`,
      sessionId,
    });
  } finally {
    if (attachments && attachments.length > 0) {
      for (const attachment of attachments) {
        await fs.unlink(attachment.path).catch(() => {});
      }
    }
    if (campaign) {
      campaign.active = false;
    }
  }
}

// Endpoint to get session status
app.get("/session/:sessionId", async (req, res) => {
  try {
    const sentHistory = await loadSentHistory();
    const session = sentHistory[req.params.sessionId];
    
    if (!session) {
      return res.status(404).json({ error: "Session not found" });
    }
    
    res.json({
      sent: session.sent.length,
      failed: session.failed.length,
      timestamp: session.timestamp,
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Health check endpoint
app.get("/health", (req, res) => {
  res.json({ 
    status: "ok", 
    uptime: process.uptime(),
    activeCampaigns: activeCampaigns.size,
  });
});

// Error handling middleware
app.use((err, req, res, next) => {
  console.error("Error:", err);
  
  if (err instanceof multer.MulterError) {
    if (err.code === "LIMIT_FILE_SIZE") {
      return res.status(400).json({ 
        success: false, 
        error: "File too large. Maximum size is 25MB." 
      });
    }
    return res.status(400).json({ 
      success: false, 
      error: `Upload error: ${err.message}` 
    });
  }
  
  res.status(500).json({ 
    success: false, 
    error: "An unexpected error occurred. Please try again." 
  });
});

// Graceful shutdown
process.on("SIGTERM", () => {
  console.log("SIGTERM received, closing server gracefully...");
  process.exit(0);
});

const PORT = process.env.PORT || 10002;
app.listen(PORT, () => {
  console.log(`✅ Server running on http://localhost:${PORT}`);
  console.log(`📧 Email limit per account: ${EMAILS_PER_ACCOUNT}`);
  console.log(`⏱️  Hourly send limit: ${ENFORCE_BATCH_LIMIT ? MAX_PER_HOUR : "disabled"}`);
});
