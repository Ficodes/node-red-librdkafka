const { Kafka } = require('kafkajs');
const EARLIEST_OFFSET = -2;

module.exports = function(RED) {

    function KafkaClientConf(n) {
        RED.nodes.createNode(this, n);

        this.config = {
            brokers: n.servers.split(","),
            ssl: {
                rejectUnauthorized: n.verifyservercert,
            },
            sasl: {
                mechanism: "scram-sha-512",
                username: this.credentials.user,
                password: this.credentials.password,
            }
        };
    }

    RED.nodes.registerType("kafka-client", KafkaClientConf, {
        credentials: {
            user: {
                type: "text"
            },
            password: {
                type: "password"
            },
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
            groupId: this.groupid + "-" + this.id + (process.env.POD_ID != null ? "-" + process.env.POD_ID : ""),
        });

        this.client.on(this.client.events.GROUP_JOIN, (e) => {
            if (this.initialized == false) {
                const topics = e.payload.memberAssignment;
                for (const [topic, partitions] of Object.entries(topics)) {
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
        }).then(() => {
            this.client.run({
                autoCommit: false,
                eachMessage: async ({topic, partition, message, heartbeat, pause}) => {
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
};
