package org.example;

import software.amazon.awssdk.services.sqs.model.Message;

import java.io.File;
import java.util.List;


public class Worker {
    public S3Connection s3Connection;
    private AnalyzeText analyzeText;
    private SQSConnection sqsConnection;
    public final String wtmQueueName = "sqs-worker-to-manager";
    public String wtmQueueUrl;
    public final String mtwQueueName = "sqs-manager-to-workers";
    public String mtwQueueUrl;
    public final String bucketName = "aws1-yuvaliron-workersbucket-new";


    public enum messageStatus {
        NewTask,
        Terminate
    }

    public Worker() {
        this.s3Connection = new S3Connection();
        this.analyzeText = new AnalyzeText();
        this.sqsConnection = new SQSConnection();
        this.wtmQueueUrl = sqsConnection.getOrCreateQueue(wtmQueueName);
        this.mtwQueueUrl = sqsConnection.getOrCreateQueue(mtwQueueName);
    }

    public void run(){
        while(true){
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
            List<Message> messages = sqsConnection.receiveMessages(mtwQueueUrl); //step 7 : gets messages from manager
            for(Message msg: messages){
                sqsConnection.changeVisibilityTimeout(mtwQueueUrl, msg.receiptHandle(), 1000); //prevents the same message from being processed multiple times
                String response = msg.body();
                ManagerToWorkersMsg managerToWorkersMsg= new ManagerToWorkersMsg(response);
                Action a=Action.valueOf(managerToWorkersMsg.getWorkType());
                String outPath= analyze(managerToWorkersMsg.getUrlToProcess(),a); //step 8
                String outMsg= formatMsg(managerToWorkersMsg,outPath);
                sqsConnection.sendMessage(wtmQueueUrl, outMsg); //step 10
                sqsConnection.deleteMessage(mtwQueueUrl, msg.receiptHandle()); //Removes the processed message from the SQS queue.
            }
            System.out.println("Worker received "+messages.size()+" messages");
        }
    }


    public String analyze(String url, Action a){
        try{

            File analizedfile= analyzeText.analyze(url, a); //download and analyzed at once
            String key = s3Connection.putFile(bucketName, analizedfile); //uploading the resulting file to S3.
            String path = s3Connection.getUrlOfFile(bucketName, key);
            analizedfile.delete();
            return path; //the location in s3
        }
        catch(Exception e){
            return "Error :"+ e.getMessage();
        }

    }
    private String formatMsg(ManagerToWorkersMsg managerToWorkersMsg, String outPath){
        return managerToWorkersMsg.getTaskId()+","+managerToWorkersMsg.getWorkType()+": "+managerToWorkersMsg.getUrlToProcess()+" "+outPath;
        /// msg to manager: '<jobid>,<Action>: <inputFile> <OutputFile>'
        /// msg to manager if error: '<jobid>,<Action>: <inputFile> <error desc>'
    }

    public static void main(String[] args) {
        Worker worker = new Worker();
        worker.run();

    }

}


