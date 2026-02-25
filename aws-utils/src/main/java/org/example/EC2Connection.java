package org.example;
import software.amazon.awssdk.services.ec2.Ec2Client;
import software.amazon.awssdk.services.ec2.model.Tag;
import software.amazon.awssdk.services.ec2.model.*;
import software.amazon.awssdk.services.ec2.model.IamInstanceProfileSpecification;

import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
//Bootstrapping
//When you create and boot up an EC2 node, it turns on with a specified image, and that's it. You need
//to load it with software and run the software in order to do something useful. We refer to this as
//"bootstrapping" the machine.
//As taught in class, the bootstrapping process of a new node is based on user data scripts, and
//another guide. User-data allows you to pass a shell-script to the machine, to be run when it starts
//up. Notice that the script you're passing should be encoded to base64.
//Your user-data scripts can be written in any language you want (e.g. Python, Perl, tsch, bash). bash is
//7
//a very common choice. Your scripts are going to be very simple. Nonetheless, you might find
//these bash tutorials useful.
//• Checking if a Manager Node is Active

//You can check if the manager is running by listing all your running instances, and checking if one of
//them is a manager. Use the "tags" feature of Amazon EC2 API to mark a specific instance as one
//running a Manager: using tags, CreateTagsRequest API
//•
public class EC2Connection {

    //String ami = "ami-02b297871a94f4b42"; //amazon linux 2 for us-west-2
    String ami = "ami-0fa3fe0fa7920f68e";
    int managerMax = 1;
    String TAG_VALUE_MANAGER = "Manager";
    private static final String TAG_KEY_ROLE = "Role";
    private static final String TAG_VALUE_WORKER = "Worker";
    public final String sendingQueue = "sqs-localApp-to-manager";
    public final String receivingQueue= "sqs-manager-to-localApp";
    public Ec2Client ec2;
    public String managerId;


    public EC2Connection() {
        this.ec2 = Ec2Client.create();
    }

    public void createWorkers(int count, String script) {
        if (count <= 0) return;

        System.out.println("[EC2] Launching " + count + " new Worker instances...");

        // 1. סקריפט ה-UserData לעובד
        //    הוא מוריד את ה-JAR של העובד ומריץ אותו
        //    חשוב: כאן אנחנו מעבירים ל-JAR את שמות התורים (אם בחרתם להשתמש ב-args)
        //    או פשוט מריצים אותו אם השמות הם Hardcoded.


        String encodedScript = Base64.getEncoder().encodeToString(script.getBytes());

        // 2. הגדרת התגית (Role=Worker)
        Tag tag = Tag.builder()
                .key(TAG_KEY_ROLE)
                .value(TAG_VALUE_WORKER)
                .build();

        TagSpecification tagSpec = TagSpecification.builder()
                .resourceType(ResourceType.INSTANCE)
                .tags(tag)
                .build();

        // 3. בקשת ההרצה
        RunInstancesRequest runRequest = RunInstancesRequest.builder()
                .instanceType(InstanceType.T2_MICRO) // שרת חינמי
                .imageId(ami)
                .maxCount(count)
                .minCount(count)
                .keyName("vockey")
                .userData(encodedScript)
                .iamInstanceProfile(IamInstanceProfileSpecification.builder().name("LabInstanceProfile").build())
                .tagSpecifications(tagSpec) // הדבקת התגית
                .build();

        try {
            RunInstancesResponse response = ec2.runInstances(runRequest);
            System.out.println("[EC2] Successfully launched " + response.instances().size() + " instances.");

            // הדפסת ה-ID של השרתים החדשים (לצורך דיבאג)
            for (Instance instance : response.instances()) {
                System.out.println("[EC2] New Worker ID: " + instance.instanceId());
            }

        } catch (Ec2Exception e) {
            System.err.println("[EC2] Failed to launch workers: " + e.getMessage());
        }
    }

    public void terminateAllWorkers() {
        try {
            System.out.println("[EC2Connection] Searching for active workers to terminate...");

            // 1. Filter by Tag: Name="Worker"
            Filter tagFilter = Filter.builder()
                    .name("tag:"+TAG_KEY_ROLE)
                    .values(TAG_VALUE_WORKER)
                    .build();

            // 2. Filter by State: Only running or pending instances (ignore already terminated/stopped)
            Filter stateFilter = Filter.builder()
                    .name("instance-state-name")
                    .values("running", "pending")
                    .build();

            DescribeInstancesRequest request = DescribeInstancesRequest.builder()
                    .filters(tagFilter, stateFilter)
                    .build();

            DescribeInstancesResponse response = ec2.describeInstances(request);

            List<String> instanceIds = new ArrayList<>();

            // Extract Instance IDs
            for (Reservation reservation : response.reservations()) {
                for (Instance instance : reservation.instances()) {
                    instanceIds.add(instance.instanceId());
                }
            }

            // 3. Terminate instances if any found
            if (!instanceIds.isEmpty()) {
                TerminateInstancesRequest terminateRequest = TerminateInstancesRequest.builder()
                        .instanceIds(instanceIds)
                        .build();

                ec2.terminateInstances(terminateRequest);
                System.out.printf("[EC2Connection] Successfully sent termination request for %d workers.\n", instanceIds.size());
            } else {
                System.out.println("[EC2Connection] No active workers found.");
            }

        } catch (Ec2Exception e) {
            System.err.println("[EC2Connection] Error terminating workers: " + e.awsErrorDetails().errorMessage());
        }
    }
    public void killManager() {
        try {
            System.out.println("[EC2Connection] Searching for active manager to terminate...");

            // 1. Filter by Tag: Name="Worker"
            Filter tagFilter = Filter.builder()
                    .name("tag:"+TAG_KEY_ROLE)
                    .values(TAG_VALUE_MANAGER)
                    .build();

            // 2. Filter by State: Only running or pending instances (ignore already terminated/stopped)
            Filter stateFilter = Filter.builder()
                    .name("instance-state-name")
                    .values("running", "pending")
                    .build();

            DescribeInstancesRequest request = DescribeInstancesRequest.builder()
                    .filters(tagFilter, stateFilter)
                    .build();

            DescribeInstancesResponse response = ec2.describeInstances(request);

            List<String> instanceIds = new ArrayList<>();

            // Extract Instance IDs
            for (Reservation reservation : response.reservations()) {
                for (Instance instance : reservation.instances()) {
                    instanceIds.add(instance.instanceId());
                }
            }

            // 3. Terminate instances if any found
            if (!instanceIds.isEmpty()) {
                TerminateInstancesRequest terminateRequest = TerminateInstancesRequest.builder()
                        .instanceIds(instanceIds)
                        .build();

                ec2.terminateInstances(terminateRequest);
                System.out.printf("[EC2Connection] Successfully sent termination request for %d workers.\n", instanceIds.size());
            } else {
                System.out.println("[EC2Connection] No active workers found.");
            }

        } catch (Ec2Exception e) {
            System.err.println("[EC2Connection] Error terminating workers: " + e.awsErrorDetails().errorMessage());
        }
    }


    public int countActiveWorkers() {
        int count = 0;
        try {

            Filter tagFilter = Filter.builder()
                    .name("tag:" + TAG_KEY_ROLE)
                    .values(TAG_VALUE_WORKER)
                    .build();

            // פילטר למצב פעיל (לא terminated)
            Filter stateFilter = Filter.builder()
                    .name("instance-state-name")
                    .values("running", "pending")
                    .build();

            DescribeInstancesRequest request = DescribeInstancesRequest.builder()
                    .filters(tagFilter, stateFilter)
                    .build();

            DescribeInstancesResponse response = ec2.describeInstances(request);

            for (Reservation reservation : response.reservations()) {
                count += reservation.instances().size();
            }
        } catch (Ec2Exception e) {
            System.err.println("[EC2] Failed to count workers: " + e.getMessage());
        }
        return count;
    }

    public boolean isManagerActive() {
        Filter tagFilter = Filter.builder()
                .name("tag:" + TAG_KEY_ROLE) //tag:Name : filter by tag
                .values(TAG_VALUE_MANAGER) // tagName = "Manager"
                .build();

        // 2. Create a filter for the instance state (active)
        Filter stateFilter = Filter.builder()
                .name("instance-state-name")
                .values("running", "pending")
                .build();

        // 3. Build the request with both filters
        DescribeInstancesRequest request = DescribeInstancesRequest.builder()
                .filters(tagFilter, stateFilter)
                .build();

        // 4. Call AWS to describe instances
        DescribeInstancesResponse response = ec2.describeInstances(request);

        if (response.reservations().size() > 0){
            String managerId = response.reservations().get(0).instances().get(0).instanceId();
            System.out.println("[EC2] Manager ID: " + managerId);
            return true;
        }
        return false;
    }

    public String managerInit(String script){

        // 1. Create a filter for the "Name" tag


        // 5. Check if the response found any instances
        // If the reservations list is NOT empty, it means we found at least one
        // matching instance.
        if (isManagerActive()){
            System.out.println("[EC2] Manager is already running. Skipping initialization.");
            return this.managerId;
        }

        return createManager(script);
    }




    public String createManager(String script){

        RunInstancesRequest runRequest = (RunInstancesRequest) RunInstancesRequest.builder()
                .instanceType(InstanceType.T2_MICRO) //firmware
                .imageId(ami)
                .maxCount(managerMax)
                .minCount(1)
                .keyName("vockey")
                .iamInstanceProfile(IamInstanceProfileSpecification.builder()
                        .name("LabInstanceProfile")
                        .build())
                .userData(Base64.getEncoder().encodeToString((script).getBytes())) //script = manager script
                .build();

        RunInstancesResponse response = ec2.runInstances(runRequest);
        String instanceId = response.instances().get(0).instanceId();
        software.amazon.awssdk.services.ec2.model.Tag tag = Tag.builder()
                .key(TAG_KEY_ROLE)
                .value(TAG_VALUE_MANAGER)
                .build();

        CreateTagsRequest tagRequest = CreateTagsRequest.builder()
                .resources(instanceId) //which computer to tag
                .tags(tag)
                .build();
        try {
            ec2.createTags(tagRequest);
            System.out.printf(
                    "[DEBUG] Successfully started EC2 instance %s based on AMI %s\n",
                    instanceId, ami);

        } catch (Ec2Exception e) {
            System.err.println("[ERROR] " + e.getMessage());
            System.exit(1);
        }
        return instanceId; //the indentifier of the manager
    }
}
