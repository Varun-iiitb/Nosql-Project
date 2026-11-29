package nasa.mr;

import java.io.BufferedReader;
import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.util.LinkedHashMap;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.util.VersionInfo;

/**
 * Long-running MapReduce job submitter for the Python controller (the
 * counterpart of HiveServer2 for the Hive pipeline): one JVM per run, so the
 * runtime measures the MapReduce jobs rather than repeated JVM start-up.
 *
 * Line protocol on stdin / stdout (values URL-encoded, fields separated by TAB):
 *   CONFIG  key=value ...                       Hadoop + nasa.* job settings
 *   PARSE   batch_id= input= output=            transform one batch  -> parsed= malformed=
 *   STATS   input= output=                      per-batch parsed / malformed counts
 *   QUERY   name= scope= input= output= tmp=    one mandatory query
 *   QUIT
 * Replies: "@@OK[\tk=v...]" or "@@ERR\tmessage".  Everything else Hadoop
 * prints goes to stderr (System.out is redirected), i.e. to the log file.
 */
public final class MrEngineServer {
    private final Configuration base = new Configuration();
    private int reducers = 4;

    private Map<String, String> handle(String cmd, Map<String, String> a) throws Exception {
        Map<String, String> res = new LinkedHashMap<String, String>();
        if ("VERSION".equals(cmd)) {
            res.put("version", VersionInfo.getVersion());
        } else if ("CONFIG".equals(cmd)) {
            for (Map.Entry<String, String> e : a.entrySet()) {
                base.set(e.getKey(), e.getValue());
            }
            reducers = base.getInt("nasa.reducers", 4);
        } else if ("PARSE".equals(cmd)) {
            long[] c = Jobs.parse(base, Integer.parseInt(a.get("batch_id")), a.get("input"), a.get("output"));
            res.put("parsed", String.valueOf(c[0]));
            res.put("malformed", String.valueOf(c[1]));
        } else if ("STATS".equals(cmd)) {
            Jobs.stats(base, a.get("input"), a.get("output"), reducers);
        } else if ("QUERY".equals(cmd)) {
            Jobs.query(base, a.get("name"), a.get("scope"), a.get("input"), a.get("output"), a.get("tmp"), reducers);
        } else if ("QUIT".equals(cmd)) {
            return null;
        } else {
            throw new IllegalArgumentException("unknown command: " + cmd);
        }
        return res;
    }

    static String enc(String s) throws Exception {
        return URLEncoder.encode(s, "UTF-8");
    }

    static String reply(String tag, Map<String, String> kv) throws Exception {
        StringBuilder sb = new StringBuilder("@@").append(tag);
        for (Map.Entry<String, String> e : kv.entrySet()) {
            sb.append('\t').append(e.getKey()).append('=').append(enc(e.getValue()));
        }
        return sb.toString();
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
        BufferedReader in = new BufferedReader(new InputStreamReader(System.in, "UTF-8"));
        MrEngineServer server = new MrEngineServer();
        Map<String, String> ready = new LinkedHashMap<String, String>();
        ready.put("version", VersionInfo.getVersion());
        proto.println(reply("READY", ready));

        String line;
        while ((line = in.readLine()) != null) {
            if (line.isEmpty()) {
                continue;
            }
            String[] parts = line.split("\t");
            Map<String, String> argsMap = new LinkedHashMap<String, String>();
            for (int i = 1; i < parts.length; i++) {
                int eq = parts[i].indexOf('=');
                argsMap.put(parts[i].substring(0, eq), URLDecoder.decode(parts[i].substring(eq + 1), "UTF-8"));
            }
            try {
                Map<String, String> res = server.handle(parts[0], argsMap);
                if (res == null) {
                    proto.println("@@BYE");
                    break;
                }
                proto.println(reply("OK", res));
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
