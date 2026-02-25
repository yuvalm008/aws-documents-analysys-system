package org.example;

public class ManagerToWorkersMsg {
    private String taskId;
    private String urlToProcess;
    private String workType;
    private String messageStatus;

    public ManagerToWorkersMsg(String rawMessage) {
        parseMessage(rawMessage);
    }

    private void parseMessage(String rawMessage) {
        // Format sent: "<workType> <url>,<taskID>,<status>"
        // Example: "POS https://site.com/file.txt,Job-123,NEW_TASK"

        // 1. Split by comma
        String[] parts = rawMessage.split(",");

        // We expect at least 3 parts based on your send logic
        if (parts.length >= 3) {
            String line = parts[0]; // "POS https://site.com/file.txt"
            this.taskId = parts[1].trim(); // "Job-123"
            this.messageStatus = parts[2].trim(); // "NEW_TASK"

            // 2. Parse the 'line' part to get workType and URL
            parseLine(line);
        } else {
            System.err.println("Invalid message format: " + rawMessage);
        }
    }

    private void parseLine(String line) {
        // Split by any whitespace (tab or space)
        String[] lineParts = line.trim().split("\\s+");

        if (lineParts.length >= 2) {
            this.workType = lineParts[0];       // e.g., "POS"
            this.urlToProcess = lineParts[1];   // e.g., "https://..."
        }
    }


    public String getTaskId() { return taskId; }
    public String getUrlToProcess() { return urlToProcess; }
    public String getWorkType() { return workType; }
    public String getMessageStatus() { return messageStatus; }

    @Override
    public String toString() {
        return "ManagerToWorkersMsg{" +
                "taskId='" + taskId + '\'' +
                ", workType='" + workType + '\'' +
                ", url='" + urlToProcess + '\'' +
                ", status='" + messageStatus + '\'' +
                '}';
    }
}