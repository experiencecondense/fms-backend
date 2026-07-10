// src/utils/logger.js

const formatDate = (date = new Date()) => date.toISOString();

const logger = {
  info: (...args) => console.log(`[INFO] [${formatDate()}]`, ...args),
  warn: (...args) => console.warn(`[WARN] [${formatDate()}]`, ...args),
  error: (...args) => console.error(`[ERROR] [${formatDate()}]`, ...args),
  debug: (...args) => {
    if (process.env.DEBUG === "true") {
      console.log(`[DEBUG] [${formatDate()}]`, ...args);
    }
  },
};

export default logger;
