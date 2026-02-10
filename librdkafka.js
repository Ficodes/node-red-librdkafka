const {
    Kafka,
    CompressionTypes,
} = require('@confluentinc/kafka-javascript').KafkaJS;

module.exports = function(RED) {

    function KafkaClientConf(n) {
        RED.nodes.createNode(this, n);

        const env_prefix = n.envprefix;
        if (env_prefix) {
            const verify_server_cert_env = `${env_prefix}_INSECURE_SSL`;
            let verify_server_cert = true;
            if (verify_server_cert_env in process.env) {
                verify_server_cert = process.env[verify_server_cert_env].trim().toLowerCase() !== "true";
            }

            const kafka_servers_env = `${env_prefix}_SERVERS`;
            const kafka_servers = kafka_servers_env in process.env ? process.env[kafka_servers_env].split(",") : "localhost:9094";
            this.config = {
                "bootstrap.servers": kafka_servers,
                "enable.ssl.certificate.verification": verify_server_cert,
                "security.protocol": process.env[`${env_prefix}_SECURITY_PROTOCOL`]?? "SASL_PLAINTEXT",
            };

            const sasl_mechanism = process.env[`${env_prefix}_SASL_MECHANISM`];
            if (sasl_mechanism != null) {
                this.config["sasl.mechanism"] = sasl_mechanism;
                this.config["sasl.username"] = process.env[`${env_prefix}_SASL_PLAIN_USERNAME`];
                this.config["sasl.password"] = process.env[`${env_prefix}_SASL_PLAIN_PASSWORD`];
            }
        } else {
            this.config = {
                clientId: n.clientid || this.id,
                "bootstrap.servers": n.servers.split(","),
            }

            if (n.verifyservercert) {
                this.config.ssl = {
                    rejectUnauthorized: true,
                }
            } else {
                this.config.ssl = false;
            }
            if (n.authmechanism !== "") {
                this.config["sasl.mechanism"] = n.authmechanism;
                this.config["sasl.username"] = this.credentials.user;
                this.config["sasl.password"] = this.credentials.password;
            }
        }
    }

    RED.nodes.registerType("librdkafka-client", KafkaClientConf, {
        credentials: {
            user: {
                type: "text"
            },
            password: {
                type: "password"
            }
        }
    });

    function LibRDKafkaConsumer(n) {
        RED.nodes.createNode(this, n);

        this.clientNode = RED.nodes.getNode(n.clientNode);
        this.groupid = n.groupid;
        this.topic = n.topic;
        this.fromBeginning = n.fromBeginning;
        this.initialized = false;
        this.status({fill: "organge", shape: "dot", text: "connecting"});

        this.client = new Kafka().consumer({
            ...this.clientNode.config,
            "group.id": `${this.groupid}-${this.id}${process.env.POD_ID != null ? `-${process.env.POD_ID}` : ""}`
        });

        this.client.on(this.client.events.REBALANCING, (e) => {
            this.initialized = false;
            this.status({fill: "red", shape: "dot", text: "rebalancing"});
        });

        this.client.on(this.client.events.GROUP_JOIN, (e) => {
            this.initialized = true;
            this.status({fill: "green", shape: "dot", text: "connected"});
        });

        this.client.connect().then(() => {
            this.status({fill: "orange", shape: "dot", text: "subscribing"});
            this.client.subscribe({
                topic: this.topic,
                fromBeginning: this.fromBeginning
            });
        }).
        then(() => {
            this.client.run({
                autoCommit: true,
                eachMessage: async ({topic, partition, message}) => {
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

    RED.nodes.registerType("librdkafka-consumer", LibRDKafkaConsumer);

    function _stringify(message) {
        if (typeof message.value !== "string") {
            message.value = JSON.stringify(message.value);
        }
        return message;
    }

    function LibRDKafkaProducer(n) {
        RED.nodes.createNode(this, n);

        this.clientNode = RED.nodes.getNode(n.clientNode);
        this.groupid = n.groupid;
        this.topic = n.topic;
        this.initialized = false;
        this.status({fill: "red", shape: "dot", text: "disconnected"});

        this.producer = new Kafka().producer({
            ...this.clientNode.config,
            kafkaJS: {compression: CompressionTypes.LZ4}
        });

        this.producer.connect().then(() => {
            this.initialized = true;
            this.status({fill: "green", shape: "dot", text: "connected"});
        }).
        catch((e) => {
            this.initialized = false;
            this.status({fill: "red", shape: "dot", text: "disconnected"});
            this.error(e);
        });

        this.on("input", async (msg, send, done) => {
            try {
                const messages = (Array.isArray(msg.payload) ? msg.payload : [msg.payload]).map(_stringify);
                await this.producer.send({
                    topic: msg.topic,
                    messages,
                });
            } catch (e) {
                return done(e);
            }

            this.send(msg);
            done();
        });
    }

    RED.nodes.registerType("librdkafka-producer", LibRDKafkaProducer);

    function LibRDKafkaAdmin(n) {
        RED.nodes.createNode(this, n);

        this.clientNode = RED.nodes.getNode(n.clientNode);
        this.initialized = false;
        this.status({fill: "red", shape: "dot", text: "disconnected"});

        this.admin = new Kafka(this.clientNode.config).admin();

        this.admin.connect().then(() => {
            this.initialized = true;
            this.status({fill: "green", shape: "dot", text: "connected"});
        }).
        catch((e) => {
            this.initialized = false;
            this.status({fill: "red", shape: "dot", text: "disconnected"});
            this.error(e);
        });

        this.on("input", async (msg, send, done) => {
            try {
                const messages = Array.isArray(msg.payload) ? msg.payload : [msg.payload];
                await this.admin.createTopics({
                    topics: msg.payload
                });
            } catch (e) {
                return done(e);
            }

            this.send(msg);
            done();
        });
    }

    RED.nodes.registerType("librdkafka-admin", LibRDKafkaAdmin);
};
