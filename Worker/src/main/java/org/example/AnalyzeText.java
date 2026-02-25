package org.example;
import java.io.*;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import edu.stanford.nlp.trees.*;
import edu.stanford.nlp.parser.lexparser.LexicalizedParser;

public class AnalyzeText {

    private static final LexicalizedParser lp;

    static {
        String model = "englishPCFG.ser.gz";
        lp = LexicalizedParser.loadModel(model);
        lp.setOptionFlags("-retainTMPSubcategories");
    }

    /**
     * Step 1: Download - Now throws IOException so the Worker can catch it.
     */
    public static File downloadUrlToTempFile(String webUrl) throws IOException {
        URL url = new URL(webUrl);
        File tempFile = File.createTempFile("source_text_", ".txt");

        // try-with-resources is still needed to close the stream,
        // but we don't catch the exception here.
        try (InputStream in = url.openStream()) {
            Files.copy(in, tempFile.toPath(), StandardCopyOption.REPLACE_EXISTING);
        }
        return tempFile;
    }

    /**
     * Step 2: Analyze - Now throws IOException.
     */
    public static File analyze(String url, Action action) throws IOException {
        // If download fails, this throws IOException immediately to the Worker
        File inputFile = downloadUrlToTempFile(url); //step 8

        File outputFile = File.createTempFile("analysis_result_", ".txt");

        try (BufferedReader reader = new BufferedReader(new FileReader(inputFile));
             PrintWriter fileWriter = new PrintWriter(new FileWriter(outputFile))) {

            String line;
            while ((line = reader.readLine()) != null) {
                String lineTrimmed = line.trim();
                if (lineTrimmed.isEmpty()) {
                    fileWriter.println();
                    continue;
                }

                try {
                    // We KEEP this inner try/catch.
                    // If one specific sentence fails to parse, we don't want to
                    // crash the whole file download/upload process.
                    // We just mark that line as failed in the output file.
                    //step 9- analyze
                    Tree parseTree = lp.parse(lineTrimmed);
//                    System.out.println("Successfully parsed line: " + lineTrimmed);

                    String outputFormat = "";
                    switch (action) {
                        case POS: outputFormat = "wordsAndTags"; break;
                        case CONSTITUENCY: outputFormat = "penn"; break;
                        case DEPENDENCY: outputFormat = "typedDependencies"; break;
                    }

                    StringWriter sw = new StringWriter();
                    PrintWriter pw = new PrintWriter(sw);
                    TreePrint tp = new TreePrint(outputFormat);
                    tp.printTree(parseTree, pw);

                    fileWriter.print(sw.toString().trim());
                    fileWriter.println();

                } catch (Exception e) {
                    // Write the parsing error to the output file for this specific line
                    fileWriter.println("Failed to parse line: " + lineTrimmed + ". Error: " + e.getMessage());
                }
            }
        } finally {
            // Ensure input file is deleted even if an error occurs in the loop
            if (inputFile != null && inputFile.exists()) {
                inputFile.delete();
            }
        }

        return outputFile;
    }



}