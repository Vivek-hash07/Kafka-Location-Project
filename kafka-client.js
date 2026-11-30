import "dotenv/config";
import fs from "node:fs";

import { Kafka } from "kafkajs";

const brokers = (process.env.KAFKA_BROKER || "localhost:9092").split(",");

function getCaCert() {
  // Local: prefer file path. Render: set KAFKA_CA to the full PEM text.
  if (process.env.KAFKA_CA_PATH) {
    return fs.readFileSync(process.env.KAFKA_CA_PATH, "utf-8");
  }
  if (process.env.KAFKA_CA) {
    return process.env.KAFKA_CA.replace(/\\n/g, "\n");
  }
  return null;
}

const config = {
  clientId: process.env.KAFKA_CLIENT_ID || "kafka-client",
  brokers,
};

if (process.env.KAFKA_USERNAME && process.env.KAFKA_PASSWORD) {
  const ca = getCaCert();

  if (!ca) {
    throw new Error(
      "Missing Kafka CA. Set KAFKA_CA_PATH (local) or KAFKA_CA (Render).",
    );
  }

  config.ssl = { ca: [ca], rejectUnauthorized: true };

  config.sasl = {
    mechanism: "scram-sha-256",
    username: process.env.KAFKA_USERNAME,
    password: process.env.KAFKA_PASSWORD,
  };
}

export const kafkaClient = new Kafka(config);
