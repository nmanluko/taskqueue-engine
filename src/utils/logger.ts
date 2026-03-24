// src/utils/logger.ts
import winston from 'winston';

export class Logger {
  private logger: winston.Logger;

  constructor(context: string) {
    this.logger = winston.createLogger({
      level: process.env.LOG_LEVEL || 'info',
      format: winston.format.combine(
        winston.format.timestamp(),
        winston.format.colorize(),
        winston.format.printf(({ timestamp, level, message, ...meta }) => {
          const metaStr = Object.keys(meta).length ? ` ${JSON.stringify(meta)}` : '';
          return `${timestamp} [${context}] ${level}: ${message}${metaStr}`;
        })
      ),
      transports: [new winston.transports.Console()],
    });
  }

  info(msg: string, meta?: object) { this.logger.info(msg, meta); }
  warn(msg: string, meta?: object) { this.logger.warn(msg, meta); }
  error(msg: string, meta?: object) { this.logger.error(msg, meta); }
  debug(msg: string, meta?: object) { this.logger.debug(msg, meta); }
}
