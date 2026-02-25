package org.example;

//The application resides on a local (non-cloud) machine. Once started it:
//o Checks if a Manager node is active on the EC2 cloud. If it is not, the application will start the
//manager node.
//o Uploads the input file to S3.
//o Sends a message to an SQS queue, stating the location of the file on S3
//o Checks an SQS queue for a message indicating the process is done and the response (the
//                                                                                             summary file) is available on S3.
//o Gets the summary output file from S3.
//o In case of terminate mode (as defined by the command-line argument), sends a termination
//message to the Manager.
//IMPORTANT: There might be more than one than one local application running at the same time.


import software.amazon.awssdk.services.sqs.model.Message;

import java.io.File;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

public class LocalApplication {

    public String managerId;
    public String mtlBucketQueueName; //same as recivingQueue from manager
    public final String ltmQueueName = "sqs-localapp-to-manager";
    public String ltmQueueUrl;
    public String mtlQueueUrl;
    public SQSConnection sqsConnection;
    public S3Connection s3Connection;
    public EC2Connection ec2Connection;
    public enum messageStatus{
        NewTask,
        Terminate
    }

    // New fields for arguments
    private String inputFileName;
    private String outputFileName;
    private int messagesPerWorker; // n
    private boolean terminate;

    public final String jarBucket = "jarbucket"+"-"+UUID.randomUUID().toString();

    public LocalApplication(String inputFileName, String outputFileName, int n, boolean terminate){

        //fields init
        this.ec2Connection = new EC2Connection();
        this.mtlBucketQueueName= "aws1-yuvaliron-"+UUID.randomUUID().toString();
        this.sqsConnection = new SQSConnection();
        this.s3Connection = new S3Connection();

        //args init
        this.inputFileName = inputFileName;
        this.outputFileName = outputFileName;
        this.messagesPerWorker = n;
        this.terminate = terminate;
        //Assuming manager already created the queues.

    }
    private void run(){
        String key= uploadFile(); //step 1 - upload file to s3
        initSendingQueue(); //step 2 - init sending queue
        sendMessage(key); //step 2 - sending message to local apps to manager queue
        initManagerIfNotExists(); //step 3- checking if manager exist and if not creating new one and uploading the jar
        waitForRespons(); // step 14 -waiting for the sqs messege with the output html fie, saves it a
        if(terminate){
            sendTerminateMessage();//step 17
        }
        try {
            cleanResorces();
        }
        catch (InterruptedException e){}

    }

    private void createBucket(){
        s3Connection.createBucketIfNotExists(mtlBucketQueueName);
    }

    private String  uploadFile(){
        createBucket();
        return s3Connection.putFile(mtlBucketQueueName,"Resources/"+inputFileName); //the location in s3

    }

    private void initSendingQueue(){ //for receiving the manger will make the queue
        this.ltmQueueUrl= sqsConnection.getOrCreateQueue(ltmQueueName);
    }

    private void initManagerIfNotExists(){
        if (ec2Connection.isManagerActive()){
            this.managerId = ec2Connection.managerId;
            System.out.println("[LocalApplication] Manager is already running. Skipping uploading jars.");
        }
        else{
           initManager();
        }

    }
    private void initManager(){
        s3Connection.createBucketIfNotExists(jarBucket);
        s3Connection.uploadFile(jarBucket, "manager.jar", new File("out/artifacts/Manager_jar/Manager.jar"));
        s3Connection.uploadFile(jarBucket, "worker.jar", new File("out/artifacts/Worker_jar/Worker.jar"));

        String script = String.format(
                "#!/bin/bash\n" +
                        "yum update -y\n" +
                        "yum install java-17-amazon-corretto -y\n" +
                        "cd /home/ec2-user\n" +
                        "echo \"Downloading manager.jar\"\n" +
                        "aws s3 cp s3://%s/manager.jar .\n" +
                        // השינוי הוא בשורה הבאה:
                        "java -jar manager.jar %s > /dev/console 2>&1", //to see all logs and system.out...
                jarBucket,
                jarBucket
        );
        ec2Connection.managerInit(script);
    }

    public String newTaskFormatMsg(String s3Key){
        return mtlBucketQueueName+","+s3Key+","+messagesPerWorker;
    }

    public String sendTerminateMessage() {
        String fullMessage =  "true";
        sqsConnection.sendMessage(ltmQueueUrl, fullMessage);
        return fullMessage;
    }



    public void sendMessage(String key){ //sending message to manager indicating where the file is and the name of the reciving queue
        String fullMessage = newTaskFormatMsg(key);
        sqsConnection.sendMessage(ltmQueueUrl, fullMessage);
        this.mtlQueueUrl= sqsConnection.getOrCreateQueue(mtlBucketQueueName);
    }



    private void waitForRespons(){
        while(true){
            try {
                Thread.sleep(1000); //to make sure we see the response was removed from the queue
            } catch (InterruptedException e) {
                e.printStackTrace();
            }

            List<Message> responses = sqsConnection.receiveMessages(mtlQueueUrl); //step 14 : reads the sqs message
            if(!responses.isEmpty()){ //response received
                    Message response = responses.get(0);
                    String responseString = responses.get(0).body();
                    File result= new File("Resources/"+outputFileName+ ".html");
                    s3Connection.downloadFile(mtlBucketQueueName,responseString , result);//step 15+16
                    sqsConnection.deleteMessage(mtlQueueUrl,response.receiptHandle());
                    break;
            }
        }
    }

    private void cleanResorces() throws InterruptedException {
        try{
            System.out.println("Waiting 60 seconds to delete queues");
            TimeUnit.SECONDS.sleep(60);
        }
        catch (InterruptedException e){

        }
        System.out.println("Deleting queues");
        sqsConnection.deleteQueue(mtlBucketQueueName); //V
        //empty bucket and delete two


    }


//inputFileName outPutFileName n
    public static void main(String[] args) {
    // Validation
    if (args.length < 3) {
        System.out.println("Usage: java -jar LocalApplication.jar <inputFileName> <outputFileName> <n> [terminate]");
        return;
    }

    String inputFileName = args[0];
    String outputFileName = args[1];
    int n = Integer.parseInt(args[2]);
    boolean terminate = false;
    if (args.length>3 ){ //terminate
        terminate= (args[3].equals("terminate"));
    }

    // Check for optional terminate flag
    System.out.println("Starting App with: Input=" + inputFileName + ", Output=" + outputFileName + ", n=" + n + ", Terminate=" + terminate);

    LocalApplication app = new LocalApplication(inputFileName, outputFileName, n, terminate);
    app.run();


}


}
