const { CompressionTypes, CompressionCodecs, Kafka } = require('kafkajs');
const LZ4 = require('kafkajs-lz4');
const EARLIEST_OFFSET = -2;

CompressionCodecs[CompressionTypes.LZ4] = new LZ4().codec

module.exports = function(RED) {

    function KafkaClientConf(n) {
        RED.nodes.createNode(this, n);

        const env_prefix = n.envprefix;
        const verify_server_cert_env = `${env_prefix}_INSECURE_SSL`;
        let verify_server_cert = true;
        if (verify_server_cert_env in process.env) {
            verify_server_cert = process.env[verify_server_cert_env].trim().toLowerCase() != "true";
        }

        const kafka_servers_env = `${env_prefix}_SERVERS`;
        const kafka_servers = kafka_servers_env in process.env ? process.env[kafka_servers_env].split(",") : "localhost:9094";
        this.config = {
            clientId: process.env.POD_ID,
            brokers: kafka_servers,
            ssl: {
                rejectUnauthorized: verify_server_cert
            }
        };

        const sasl_mechanism = process.env[`${env_prefix}_SASL_MECHANISM`];
        if (sasl_mechanism != null) {
            this.config.sasl = {
                mechanism: sasl_mechanism,
                username: process.env[`${env_prefix}_SASL_PLAIN_USERNAME`],
                password: process.env[`${env_prefix}_SASL_PLAIN_PASSWORD`]
            };
        }
    }

    RED.nodes.registerType("kafka-client", KafkaClientConf, {
        credentials: {
            user: {
                type: "text"
            },
            password: {
                type: "password"
            }
        }
    });

    function KafkaJSConsumer(n) {
        RED.nodes.createNode(this, n);

        this.clientNode = RED.nodes.getNode(n.clientNode);
        this.groupid = n.groupid;
        this.topic = n.topic;
        this.fromBeginning = n.fromBeginning;
        this.initialized = false;

        this.client = new Kafka(this.clientNode.config).consumer({
            groupId: `${this.groupid}-${this.id}${process.env.POD_ID != null ? `-${process.env.POD_ID}` : ""}`
        });

        this.client.on(this.client.events.GROUP_JOIN, (e) => {
            if (this.initialized == false) {
                const topics = e.payload.memberAssignment;
                for (const [
                        topic,
                        partitions
                    ] of Object.entries(topics)) {
                    partitions.forEach((partition) => {
                        this.client.seek({topic, partition, offset: EARLIEST_OFFSET});
                    });
                }
                this.initialized = true;
            }
        });

        this.client.connect().then(() => {
            this.client.subscribe({
                topic: this.topic,
                fromBeginning: this.fromBeginning
            });
        }).
        then(() => {
            this.client.run({
                autoCommit: false,
                eachMessage: async ({topic, partition, message, _heartbeat, _pause}) => {
                    message.topic = topic;
                    message.partition = partition;
                    const msg = {
                        payload: message
                    };
                    this.send(msg);
                }
            });
        });
    }

    RED.nodes.registerType("kafkajs-consumer", KafkaJSConsumer);

    function KafkaJSProducer(n) {
        RED.nodes.createNode(this, n);

        this.clientNode = RED.nodes.getNode(n.clientNode);
        this.groupid = n.groupid;
        this.topic = n.topic;
        this.initialized = false;
        this.status({fill: "red", shape: "ring", text: "disconnected"});

        this.producer = new Kafka(this.clientNode.config).producer();

        this.producer.connect().then(() => {
            this.initialized = true;
            this.status({fill: "green", shape: "dot", text: "connected"});
        }).
        catch((e) => {
            this.initialized = false;
            this.status({fill: "red", shape: "ring", text: "disconnected"});
            this.error(e);
        });

        this.on("input", async (msg, send, done) => {
            try {
                const messages = Array.isArray(msg.payload) ? msg.payload : [msg];
                await this.producer.send({
                    topic: msg.topic,
                    messages,
                    compression: CompressionTypes.LZ4
                });
            } catch (e) {
                return done(e);
            }

            this.send(msg);
            done();
        });
    }

    RED.nodes.registerType("kafkajs-producer", KafkaJSProducer);
};
