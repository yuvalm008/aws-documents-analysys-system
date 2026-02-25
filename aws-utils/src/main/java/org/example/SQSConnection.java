package org.example;

import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.CreateQueueRequest;


import software.amazon.awssdk.services.sqs.model.*;

import java.util.List;

public class SQSConnection {

    private final SqsClient sqs;

    public SQSConnection() {
        // You had Region.US_WEST_2 in S3/EC2, make sure it's consistent - does not matter
        this.sqs = SqsClient.builder().region(Region.US_EAST_1).build();

    }

    public void changeVisibilityTimeout(String queueNameUrl, String receiptHandle, int timeout) {
        sqs.changeMessageVisibility(
                builder -> builder.queueUrl(queueNameUrl).receiptHandle(receiptHandle).visibilityTimeout(timeout)
        );
    }



    /**
     * Creates an SQS queue if it doesn't exist and returns its URL.
     * @param queueName The name of the queue.
     * @return The URL of the queue.
     */
    public String getOrCreateQueue(String queueName) {
        try {
            CreateQueueRequest request = CreateQueueRequest.builder()
                    .queueName(queueName)
                    .build();
            CreateQueueResponse response = sqs.createQueue(request);
            return response.queueUrl();
        } catch (SqsException e) {
            System.err.println("Error creating/getting queue: " + e.getMessage());
            throw e; // Fail fast
        }
    }


    /**
     * Sends a message to a specific queue.
     * @param queueUrl The URL of the queue.
     * @param messageBody The content of the message.
     */
    public void sendMessage(String queueUrl, String messageBody) {
        System.out.println("Sending message to queue: " + queueUrl);
        SendMessageRequest request = SendMessageRequest.builder()
                .queueUrl(queueUrl)
                .messageBody(messageBody)
                .build();
        sqs.sendMessage(request);
    }

    /**
     * Receives a list of messages from a queue.
     * @param queueUrl The URL of the queue.
     * @return A list of messages.
     */
    public List<Message> receiveMessages(String queueUrl) {
        System.out.println("Receiving messages from queue: " + queueUrl);
        ReceiveMessageRequest request = ReceiveMessageRequest.builder()
                .queueUrl(queueUrl)
                .maxNumberOfMessages(5) // Poll up to 5 messages at a time
                .waitTimeSeconds(20)      // Use long polling
                .build();

        return sqs.receiveMessage(request).messages();
    }

    /**
     * Deletes a message from a queue after it has been processed.
     * @param queueUrl The URL of the queue.
     * @param receiptHandle The receipt handle of the message to delete.
     */
    public void deleteMessage(String queueUrl, String receiptHandle) {
        DeleteMessageRequest request = DeleteMessageRequest.builder()
                .queueUrl(queueUrl)
                .receiptHandle(receiptHandle)
                .build();
        sqs.deleteMessage(request);
    }

    public void deleteQueue(String queueUrl) {
        DeleteQueueRequest request = DeleteQueueRequest.builder()
                .queueUrl(queueUrl)
                .build();
        sqs.deleteQueue(request);
    }
}
