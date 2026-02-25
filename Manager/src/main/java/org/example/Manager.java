package org.example;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.services.s3.model.*;
import software.amazon.awssdk.services.sqs.model.Message;


import java.io.*;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class Manager {

    public final String ltmQueueName = "sqs-localapp-to-manager";
    public String ltmQueueUrl;
    public final String mtwQueueName = "sqs-manager-to-workers";
    public String mtwQueueUrl;

    public final String wtmQueueName = "sqs-worker-to-manager";
    public String wtmQueueUrl;
    public SQSConnection sqsConnection;
    public S3Connection s3Connection;
    public EC2Connection ec2Connection;
    private static TasksManagement tasksManagement;
    private static ExecutorService executor = Executors.newFixedThreadPool(10);
    public final String bucketName;
    public AtomicBoolean terminate = new AtomicBoolean(false);
    private AtomicInteger activeUploads = new AtomicInteger(0);

    public enum messageStatus {
        NewTask,
        Terminate
    }

    private AtomicInteger currentWorkersCount = new AtomicInteger(0);
    public final String bucketForWorkers= "aws1-yuvaliron-workersbucket-new";
    public int MAX_WORKERS = 10;


    public Manager(String bucketName) {
        this.ec2Connection = new EC2Connection();
        this.sqsConnection = new SQSConnection();
        this.s3Connection = new S3Connection();
        tasksManagement = new TasksManagement();
        this.bucketName = bucketName;
        createQueues();
        createWorkersBucket();
    }

    public void createQueues() {
        this.ltmQueueUrl = sqsConnection.getOrCreateQueue(ltmQueueName);
        this.mtwQueueUrl = sqsConnection.getOrCreateQueue(mtwQueueName);
        this.wtmQueueUrl = sqsConnection.getOrCreateQueue(wtmQueueName);

    }
    private void createWorkersBucket(){
        s3Connection.createBucketIfNotExists(bucketForWorkers);
        System.out.println("Created bucket for workers " + bucketForWorkers);
    }


    public void run() {
        while (!terminate.get()) {
            currentWorkersCount.set(ec2Connection.countActiveWorkers());
            System.out.println("[Manager] Waiting for messages...");
            List<Message> messages = sqsConnection.receiveMessages(ltmQueueUrl);
            for (Message msg : messages) {
                LocalAppToManagerMsg localAppToManagerMsg = new LocalAppToManagerMsg(msg.body());

                if(localAppToManagerMsg.getMessageStatus()){
                    terminate.set(true);
                    sqsConnection.deleteMessage(ltmQueueUrl, msg.receiptHandle());
                    try {
                        terminate();
                    }
                    catch (InterruptedException e) {}

                    break;
                }
                activeUploads.incrementAndGet();
                executor.submit(() -> {
                    try{
                        sqsConnection.changeVisibilityTimeout(ltmQueueUrl, msg.receiptHandle(), 1000);

                        ResponseInputStream<GetObjectResponse> file=  s3Connection.getObject(localAppToManagerMsg.getBucketQueueName(), localAppToManagerMsg.getS3Key());  //step 4
                        List<String> lines = getLinesFromFile(file); //part of step 5

                        handleTask(lines, localAppToManagerMsg); //send messages to workers and init workers
                        sqsConnection.deleteMessage(ltmQueueUrl, msg.receiptHandle()); //only after the task is handled
                        System.out.println("Deleted message from local app");
                    }
                    catch (Exception e) {
                        e.printStackTrace();
                    }
                    finally {
                        activeUploads.decrementAndGet();
                    }
                });
            }

            handleWorkersResult(); //there is thread to handle the reduce

            // Small sleep to prevent 100% CPU usage if queues are empty
             try { Thread.sleep(100); } catch (InterruptedException e) { e.printStackTrace(); }
        }
        try {
            terminate();
        }
        catch (InterruptedException e) {
            e.printStackTrace();
        }

    }

    public void  handleWorkersResult(){ //step 11
        List<Message> doneMessages = sqsConnection.receiveMessages(wtmQueueUrl);
        for (Message msg : doneMessages) {
            // This part is usually fast (updating a counter), so we can do it in the main loop
            // or also offload to a thread if you want to be super safe.
            handleWorkerResult(msg);
            sqsConnection.deleteMessage(wtmQueueUrl, msg.receiptHandle()); //delete messages from workers
        }
    }

    //once terminate - do not accept any new messages
    public void terminate() throws InterruptedException {
        while (activeUploads.get() > 0) {
            try {
                System.out.println("[Manager] Still processing " + activeUploads.get() + " files...");
                Thread.sleep(1000); // Check every second
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
        }
        while (!tasksManagement.isEmpty()){
            handleWorkersResult();
        }
        System.out.println("[Manager] Starting termination process...");

        // 1. Stop the thread pool
        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
        }
        //terminate workers
        ec2Connection.terminateAllWorkers();
        sqsConnection.deleteQueue(mtwQueueUrl);
        sqsConnection.deleteQueue(wtmQueueUrl);
        sqsConnection.deleteQueue(ltmQueueUrl);
        TimeUnit.SECONDS.sleep(10);
        ec2Connection.killManager();
    }


    private List<String> getLinesFromFile(ResponseInputStream<GetObjectResponse> s3Stream) {
        List<String> lines = new ArrayList<>();

        // Wrap the S3 stream in a Reader and then a BufferedReader
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(s3Stream))) {
            String line;
            while ((line = reader.readLine()) != null) {
                // Optional: Trim whitespace if you want clean lines
                // line = line.trim();
                if (!line.isEmpty()) {
                    lines.add(line);
                }
            }
        } catch (IOException e) {
            System.err.println("Error reading S3 stream: " + e.getMessage());
        }

        return lines;
    }


    public void handleTask(List<String> fileLines, LocalAppToManagerMsg msg)  {
        //all the relevant data for the worker
        int tasks = fileLines.size();
        String taskID= msg.getBucketQueueName()+msg.getS3Key();
        tasksManagement.addNewJob(taskID,tasks,msg.getBucketQueueName());

        // 4. Send tasks to SQS
        // IMPORTANT: Pass the 'localAppId' to the worker!
        for (String line : fileLines) {
            String m = line + "," + taskID + ","+ messageStatus.NewTask.toString();
            sqsConnection.sendMessage(mtwQueueUrl, m); //step 5
        }
        checkAndScaleWorkers(tasks,msg.getWorkersPerTask());
    }

    private void handleWorkerResult(Message msg) { //step 11

        String body = msg.body();
        String[] msgBody= body.split(",");

        String jobId = msgBody[0]; //the indicator of the job
        String result = msgBody[1]; //<Action><input file><output file>


        // Update the specific job's progress
        boolean isJobFinished = tasksManagement.handleWorkerResult(jobId, result);

        if (isJobFinished) {
            executor.submit(() -> {
                // 1. Generate HTML
                List<String> allResults = tasksManagement.getResults(jobId);
                File htmlFile = createHtml(allResults);//step 12

                // 2. Upload HTML to S3
                String htmlKey = s3Connection.putFile(tasksManagement.getReturnQname(jobId), htmlFile);//step 12

                // 3. Notify the specific Local App
                // (We assume the LocalApp is listening to a queue we agreed on, or a specific queue)
                sqsConnection.sendMessage(tasksManagement.getReturnQname(jobId), htmlKey);// step 13

                // 4. Cleanup
                tasksManagement.removeJob(jobId);
            });
        }
    }


    public File createHtml(List<String> results){
        StringBuilder htmlContent = new StringBuilder();
        htmlContent.append("<html><body><h1>Analysis Results</h1>\n");

        for (String line : results) {
            htmlContent.append("<p>").append(line).append("</p>\n");
        }
        htmlContent.append("</body></html>");


        String localFileName = "summary-" + java.util.UUID.randomUUID() + ".html";
        File file = new File(localFileName);

        try (FileWriter writer = new FileWriter(file)) {
            writer.write(htmlContent.toString());
        } catch (IOException e) {
            e.printStackTrace();
            return null;
        }

        return file;
    }


    private synchronized void checkAndScaleWorkers(int totalTasks, int workersPerTask) { //step 6
        int workersNeeded = (int) Math.ceil((double) totalTasks / workersPerTask);
        int currentWorkers = currentWorkersCount.get();

        int workersToCreate = workersNeeded - currentWorkers;

        if (workersToCreate <= 0) {
            System.out.println("[Manager] Enough workers are already running. Active: " + currentWorkers + ", Needed: " + workersNeeded);
            return;
        }

        int availableSlots = MAX_WORKERS - currentWorkers;
        int finalWorkersToCreate = Math.min(workersToCreate, availableSlots);

        if (finalWorkersToCreate > 0) {
            System.out.printf("[Manager] Scaling up! Creating %d new workers (Needed: %d, Active: %d, Max: %d)\n",
                    finalWorkersToCreate, workersNeeded, currentWorkers, MAX_WORKERS);
            System.out.println("Bucket name " + bucketName);

            String script = String.format(
                    "#!/bin/bash\n" +
                            "yum update -y\n" +
                            "yum install java-17-amazon-corretto -y\n" + // <--- חובה להוסיף!
                            "cd /home/ec2-user\n" +
                            "aws s3 cp s3://%s/worker.jar worker.jar\n" +
                            "java -jar worker.jar",
                    bucketName
            );
            currentWorkersCount.addAndGet(finalWorkersToCreate);
            ec2Connection.createWorkers(finalWorkersToCreate, script);
        } else {
            System.out.println("[Manager] Cannot scale up further. Reached maximum worker limit (" + MAX_WORKERS + "). Tasks will wait.");
        }
    }


    public static void main(String[] args) {
        System.out.println("[Manager] Starting...");
        Manager manager = new Manager(args[0]);
        manager.run();
    }


}