package org.example;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.*;
import software.amazon.awssdk.core.sync.RequestBody;

import software.amazon.awssdk.core.sync.ResponseTransformer;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;


import java.io.BufferedInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.UUID;
import java.io.File;

public class S3Connection {

    private final S3Client s3;

    public S3Connection() {
            this.s3 = S3Client.builder().region(Region.US_EAST_1).build(); //was us-west-2 - needs to be the same as ec2
    }

    public void createBucketIfNotExists(String bucketName) {
        try {
            s3.createBucket(CreateBucketRequest
                    .builder()
                    .bucket(bucketName)
//                    .createBucketConfiguration(
//                            CreateBucketConfiguration.builder()
//                                    .locationConstraint(BucketLocationConstraint.US_WEST_2)
//                                    .build())
                    .build());
            s3.waiter().waitUntilBucketExists(HeadBucketRequest.builder()
                    .bucket(bucketName)
                    .build());
            enablePublicAccess(bucketName); //to make public
        } catch (S3Exception e) {
            System.out.println(e.getMessage());
        }
    }

    private void enablePublicAccess(String bucketName) {
        try {
            // Step A: Turn off "Block Public Access"
            PublicAccessBlockConfiguration pubAccessConfig = PublicAccessBlockConfiguration.builder()
                    .blockPublicAcls(false)
                    .ignorePublicAcls(false)
                    .blockPublicPolicy(false)
                    .restrictPublicBuckets(false)
                    .build();

            s3.putPublicAccessBlock(PutPublicAccessBlockRequest.builder()
                    .bucket(bucketName)
                    .publicAccessBlockConfiguration(pubAccessConfig)
                    .build());

            // Step B: Apply Public Read Policy
            String policyText = "{\n" +
                    "  \"Version\": \"2012-10-17\",\n" +
                    "  \"Statement\": [\n" +
                    "    {\n" +
                    "      \"Sid\": \"PublicReadGetObject\",\n" +
                    "      \"Effect\": \"Allow\",\n" +
                    "      \"Principal\": \"*\",\n" +
                    "      \"Action\": \"s3:GetObject\",\n" +
                    "      \"Resource\": \"arn:aws:s3:::" + bucketName + "/*\"\n" +
                    "    }\n" +
                    "  ]\n" +
                    "}";

            s3.putBucketPolicy(PutBucketPolicyRequest.builder()
                    .bucket(bucketName)
                    .policy(policyText)
                    .build());

            System.out.println("Bucket " + bucketName + " is now public.");

        } catch (S3Exception e) {
            System.err.println("Failed to set public access: " + e.getMessage());
        }
    }


    public String uploadFile(String bucketName, String key, File file) {
        System.out.println("Uploading file " + file.getName() + " to bucket " + bucketName);
        s3.putObject(
                builder -> builder.bucket(bucketName).key(key).build(),
                file.toPath()
        );
        System.out.println("File " + file.getName() + " uploaded successfully to bucket " + bucketName);
        return "s3://" + bucketName + "/" + key;
    }


    public String putFile(String bucketName, String exampleFileURL) {
        String key = UUID.randomUUID().toString();
        Path path = Paths.get(exampleFileURL);
        PutObjectRequest request = PutObjectRequest.builder()
                .bucket(bucketName) // Assumes bucketName is a class member
                .key(key)       // Use the dynamic file name as the key
                .build();

        PutObjectResponse response = s3.putObject(request, path);
        return key;
    }


    public static void downloadFileFromUrl(String fileUrl, String destinationPath) {
        try (BufferedInputStream in = new BufferedInputStream(new URL(fileUrl).openStream());
             FileOutputStream fileOutputStream = new FileOutputStream(destinationPath)) {

            byte[] dataBuffer = new byte[1024];
            int bytesRead;
            while ((bytesRead = in.read(dataBuffer, 0, 1024)) != -1) {
                fileOutputStream.write(dataBuffer, 0, bytesRead);
            }

            System.out.println("File downloaded successfully to: " + destinationPath);

        } catch (IOException e) {
            System.err.println("Error downloading file: " + e.getMessage());
            e.printStackTrace();
        }
    }

    public String getUrlOfFile(String bucketName, String key){
        GetUrlRequest getUrlRequest = GetUrlRequest.builder()
                .bucket(bucketName)
                .key(key)
                .build();
        return s3.utilities().getUrl(getUrlRequest).toString();
    }

    public String putFile(String bucketName, File fileToUpload) {
        String key = UUID.randomUUID().toString();

        PutObjectRequest request = PutObjectRequest.builder()
                .bucket(bucketName)
                .key(key)
                .build();

        // Use RequestBody.fromFile to upload the File object directly
        s3.putObject(request, RequestBody.fromFile(fileToUpload));

        return key;
    }


    public ResponseInputStream<GetObjectResponse> getObject(String bucketName, String key) {
        return s3.getObject(GetObjectRequest.builder().bucket(bucketName).key(key).build());
    }


    public void downloadFile(String bucketName, String key, String destinationPath) {
        try {
            GetObjectRequest request = GetObjectRequest.builder()
                    .bucket(bucketName)
                    .key(key)
                    .build();

            // ResponseTransformer.toFile downloads directly to the disk
            s3.getObject(request, ResponseTransformer.toFile(Paths.get(destinationPath)));

            System.out.println("File downloaded successfully to: " + destinationPath);

        } catch (Exception e) {
            System.err.println("Error downloading from S3: " + e.getMessage());
        }
    }
    public void downloadFile(String bucketName, String key, File file) {

        try {
            // Ensure the parent directory exists
            Path parentDir = file.toPath().getParent();
            if (parentDir != null) {
                Files.createDirectories(parentDir);
            }

            // if file exists locally - delete it
            if (file.exists()) {
                file.delete();
            }

            s3.getObject(
                    builder -> builder.bucket(bucketName).key(key).build(),
                    file.toPath()
            );
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    //to uploade public file
//    public String putFile(String localFilePath, String keyInBucket, boolean isPublic) {
//
//        // ממיר את הנתיב מ-String לאובייקט Path
//        Path path = Paths.get(localFilePath);
//
//        // 1. מתחילים לבנות את הבקשה
//        PutObjectRequest.Builder requestBuilder = PutObjectRequest.builder()
//                .bucket(bucketName) // משתמש בשם הדלי שהוגדר בקלאס
//                .key(keyInBucket);
//
//        // 2. *** זה השינוי להפיכת הקובץ לציבורי ***
//        //    אם הדגל isPublic הוא true, אנחנו מוסיפים הרשאת "קריאה-ציבורית"
//        if (isPublic) {
//            requestBuilder.acl(ObjectCannedACL.PUBLIC_READ);
//        }
//
//        // 3. בונים את הבקשה הסופית
//        PutObjectRequest request = requestBuilder.build();
//
//        // 4. מבצעים את ההעלאה
//        try {
//            // *** זה התיקון הקריטי ל-SDK v2 ***
//            // חייבים לעטוף את הנתיב ב-RequestBody.fromFile
//            PutObjectResponse response = s3.putObject(request, RequestBody.fromFile(path));
//
//            System.out.printf("[S3] Successfully uploaded file %s to bucket %s. ETag: %s\n", keyInBucket, bucketName, response.eTag());
//            return keyInBucket;
//
//        } catch (S3Exception e) {
//            System.err.println("[S3] FAILED to upload file. Error: " + e.getMessage());
//            e.printStackTrace();
//            return null;
//        }
//    }
}

