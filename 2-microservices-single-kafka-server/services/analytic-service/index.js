import { Kafka } from "kafkajs";

const kafka = new Kafka({
  clientId: "analytic-service",
  brokers: ["localhost:9092", "localhost:9093", "localhost:9094"],
});

const consumer = kafka.consumer({
  groupId: "analytics-service",
});

const run = async () => {
  try {
    await consumer.connect();
    await consumer.subscribe({
      topics: ["payment-successful", "order-successful", "email-successful"],
      fromBeginning: true,
    });

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        switch (topic) {
          case "payment-successful":
            {
              const value = message.value.toString();
              const { userId, cart } = JSON.parse(value);

              const total = cart
                .reduce((acc, item) => acc + item.price, 0)
                .toFixed(2);
              console.log(`Analytic consumer: ${userId} paid ${total}`);
            }
            break;

          case "order-successful":
            {
              const value = message.value.toString();
              const { userId, orderId } = JSON.parse(value);

              console.log(
                `Analytic consumer: Order created orderID:${orderId} for user ${userId}`
              );
            }
            break;

          case "email-successful":
            {
              const value = message.value.toString();
              const { userId, emailId } = JSON.parse(value);

              console.log(
                `Analytic consumer: Email Id: ${emailId} sent to userID: ${userId}`
              );
            }
            break;

          default:
            break;
        }
      },
    });
  } catch (error) {
    console.log(error.message);
  }
};

run();
