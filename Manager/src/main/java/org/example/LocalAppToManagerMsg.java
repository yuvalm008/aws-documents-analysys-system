package org.example;

public class LocalAppToManagerMsg {
    private String localAppId;
    private String s3Key;
    private boolean messageStatus;
    private  int workersPerTask;


    public LocalAppToManagerMsg(String jsonMessage) {
        parseMessage(jsonMessage);
    }

    private void parseMessage(String jsonMessage) {
        // Remove opening and closing braces and whitespace


        // Split by commas (not within quotes)
        String[] pairs = jsonMessage.split(",");
        if(pairs.length==1){
            this.messageStatus=true;
        }
        else {
            this.localAppId=pairs[0];
            this.s3Key=pairs[1];
            this.messageStatus= false;
            this.workersPerTask=Integer.parseInt(pairs[2]);
        }






    }

    public String getBucketQueueName() {
        return localAppId;
    }

    public String getS3Key() {
        return s3Key;
    }

    public Boolean getMessageStatus() {
        return messageStatus;
    }
    public int getWorkersPerTask() { return workersPerTask; }

    @Override
    public String toString() {
        return "TaskMessage{" +
                "localAppId='" + localAppId + '\'' +
                ", s3Key='" + s3Key + '\'' +
                ", messageStatus='" + messageStatus + '\'' +
                ", workersPerTask=" + workersPerTask +
                '}';
    }
}

