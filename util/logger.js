import pino from 'pino'
import { join } from 'path'

// Deployments can send the log files to a mounted directory; unset keeps
// the original working-directory files.
const logDir = process.env.LOG_DIR
const logFile = name => (logDir ? join(logDir, name) : name)

export const logger = pino({
  level: process.env.PINO_LOG_LEVEL || 'trace',
  bindings: () => {
    return {
      node_version: process.version,
    }
  },
  transport: {
    targets: [
      { level: 'info', target: 'pino/file', options: { destination: logFile('app.log') } },
      { level: 'error', target: 'pino/file', options: { destination: logFile('error.log') } },
      {
        target: 'pino/file',
        options: { destination: 1 },
      },
    ],
  },
  timestamp: pino.stdTimeFunctions.isoTime,
})
