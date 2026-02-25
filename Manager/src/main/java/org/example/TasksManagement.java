package org.example;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

public class TasksManagement {

    //When new message from local application arrvies -> key+name indicates where is the mesage .
    //Manager -> scans the SQS -> sees new message.
    //Manager -> HashMap adds new line -> addNEwJob(taskId, totalLines)
    //Workers -> gets the data. prefroms the anayze -> once the worker is finished -> sends SQS message, with : taskId, reasultLine.
    //Message -> gets the message from the worker -> handleWorkerResult ->
    //Manager -> fnisihed. from the mangaer -> get reasult and deletes.
    //resultLIne= <Type>: <originURL> <S3outputURL>


    // Key: The ID of the Local App (or the specific Job ID)
    // Value: The object tracking that job's progress
    private ConcurrentHashMap<String, analyzeProgress> fileToReasults = new ConcurrentHashMap<>();

    // Inner class to hold the state of ONE job
    public static class analyzeProgress {
        public int remainingJobs = 0;
        public String mtlSqsName;

        public List<String> results = new ArrayList<>(); // Stores the lines for the HTML

        public analyzeProgress(int totalTasks, String mtlSqsName) {
            this.remainingJobs = totalTasks;
            this.mtlSqsName = mtlSqsName;
        }
    }

    // Called when Manager gets a NEW input file from Local App
    public void addNewJob(String taskId, int totalLines, String mtlSqsName) {
        fileToReasults.put(taskId, new analyzeProgress(totalLines, mtlSqsName));
    }

    // Called when Manager gets a DONE message from a Worker
    // Returns TRUE if the job is completely finished
    public boolean handleWorkerResult(String taskId, String resultLine) {
        analyzeProgress job = fileToReasults.get(taskId); //the object of the
        //taskId + results of the workers.

        if (job == null) return false; // Should not happen


        synchronized (job) {
            job.results.add(resultLine);
            job.remainingJobs--;

            // Check if we are done
            return job.remainingJobs==0;
        }
    }

    public boolean isEmpty() {
        return fileToReasults.isEmpty();
    }
    // Get the final results to make the HTML
    public List<String> getResults(String taskId) {
        return  fileToReasults.get(taskId).results;
    }

    public String getReturnQname(String taskId) {
        return  fileToReasults.get(taskId).mtlSqsName;
    }
    // Cleanup
    public void removeJob(String taskId) {
        fileToReasults.remove(taskId);
    }
}