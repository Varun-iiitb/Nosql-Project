package nasa.pig;

import java.io.BufferedReader;
import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.util.List;
import java.util.Properties;

import org.apache.hadoop.util.VersionInfo;
import org.apache.pig.ExecType;
import org.apache.pig.PigServer;
import org.apache.pig.backend.executionengine.ExecJob;

/**
 * Long-running Pig script runner for the Python controller (the counterpart
 * of HiveServer2 for the Hive pipeline).  It executes the Pig Latin scripts in
 * pig/scripts/ with Pig's own engine (MapReduce execution engine, local mode)
 * exactly like `pig -x local -f script.pig` would, but inside one JVM per run.
 *
 * Start-up arguments: key=value Pig / Hadoop properties.
 * Line protocol on stdin / stdout (values URL-encoded, fields separated by TAB):
 *   RUN  script=<path of a .pig file>
 *   QUIT
 * Replies: "@@OK" or "@@ERR\tmessage".  Pig's own logging goes to stderr.
 */
public final class PigEngineServer {
    private final Properties props;

    private PigEngineServer(Properties props) {
        this.props = props;
    }

    static String version() {
        String pig = PigServer.class.getPackage().getImplementationVersion();
        if (pig == null) {
            pig = org.apache.pig.Main.getVersionString();
        }
        return pig + " on Hadoop " + VersionInfo.getVersion();
    }

    /** Runs one Pig Latin script (all of its STOREs as one batch, like the grunt shell). */
    private void runScript(String path) throws Exception {
        PigServer pig = new PigServer(ExecType.LOCAL, (Properties) props.clone());
        try {
            pig.setBatchOn();
            pig.registerScript(path);
            List<ExecJob> jobs = pig.executeBatch();
            for (ExecJob job : jobs) {
                if (job.getStatus() != ExecJob.JOB_STATUS.COMPLETED) {
                    Exception e = job.getException();
                    throw new RuntimeException("Pig job of " + path + " ended with status " + job.getStatus()
                            + (e != null ? ": " + e : ""), e);
                }
            }
        } finally {
            pig.shutdown();
        }
    }

    static String enc(String s) throws Exception {
        return URLEncoder.encode(s, "UTF-8");
    }

    static String describe(Throwable t) {
        StringBuilder sb = new StringBuilder(t.toString());
        for (Throwable c = t.getCause(); c != null && c != t; c = c.getCause()) {
            sb.append(" | caused by: ").append(c.toString());
            t = c;
        }
        return sb.toString();
    }

    public static void main(String[] args) throws Exception {
        PrintStream proto = new PrintStream(new FileOutputStream(FileDescriptor.out), true, "UTF-8");
        System.setOut(System.err);                 // keep stdout for the protocol only
        Properties props = new Properties();
        for (String a : args) {
            int eq = a.indexOf('=');
            props.setProperty(a.substring(0, eq), a.substring(eq + 1));
        }
        PigEngineServer server = new PigEngineServer(props);
        proto.println("@@READY\tversion=" + enc(version()));

        BufferedReader in = new BufferedReader(new InputStreamReader(System.in, "UTF-8"));
        String line;
        while ((line = in.readLine()) != null) {
            if (line.isEmpty()) {
                continue;
            }
            String[] parts = line.split("\t");
            try {
                if ("QUIT".equals(parts[0])) {
                    proto.println("@@BYE");
                    break;
                } else if ("RUN".equals(parts[0])) {
                    String script = null;
                    for (int i = 1; i < parts.length; i++) {
                        if (parts[i].startsWith("script=")) {
                            script = URLDecoder.decode(parts[i].substring(7), "UTF-8");
                        }
                    }
                    if (script == null) {
                        throw new IllegalArgumentException("RUN needs script=<path>");
                    }
                    server.runScript(script);
                    proto.println("@@OK");
                } else if ("VERSION".equals(parts[0])) {
                    proto.println("@@OK\tversion=" + enc(version()));
                } else {
                    throw new IllegalArgumentException("unknown command: " + parts[0]);
                }
            } catch (Throwable t) {
                StringWriter sw = new StringWriter();
                t.printStackTrace(new PrintWriter(sw));
                System.err.println(sw);
                proto.println("@@ERR\t" + enc(describe(t)));
            }
        }
        System.exit(0);
    }
}
