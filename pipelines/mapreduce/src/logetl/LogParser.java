package logetl;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.hadoop.conf.Configuration;

/**
 * Implements the canonical parsing specification (see logetl/spec.py) for the MapReduce pipeline.
 * The two regular expressions are NOT hard-coded here: the controller passes the same expressions
 * to every pipeline (configuration keys logetl.line.regex and logetl.request.regex).
 */
public final class LogParser {
    // Field separator of the structured records.  host, method and protocol can never contain a
    // tab (the regular expressions exclude it); resource_path can contain ANY character, so it is
    // written as the LAST field and read back as "everything after the 8th separator".
    public static final char SEP = '\t';
    public static final String NULL = "\\N";
    private static final String[] MONTHS =
        {"Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"};

    private final Pattern linePattern;
    private final Pattern requestPattern;

    public LogParser(Configuration conf) {
        // getRaw: the expressions must not go through Hadoop's ${var} substitution
        linePattern = Pattern.compile(conf.getRaw("logetl.line.regex"));
        requestPattern = Pattern.compile(conf.getRaw("logetl.request.regex"));
    }

    /** Returns the structured record as one SEP-delimited line, or null if the line is malformed. */
    public String parse(String line) {
        Matcher m = linePattern.matcher(line);
        if (!m.matches()) {
            return null;
        }
        String month = null;
        for (int i = 0; i < MONTHS.length; i++) {
            if (MONTHS[i].equals(m.group(5))) {
                month = (i < 9 ? "0" : "") + (i + 1);
            }
        }
        String logDate = m.group(6) + "-" + month + "-" + m.group(4);
        String timestamp = logDate + " " + m.group(7) + ":" + m.group(8) + ":" + m.group(9);
        int logHour = Integer.parseInt(m.group(7));
        String request = m.group(11);
        int status = Integer.parseInt(m.group(12));        // exactly three digits
        // bytes: '-' or missing means 0 (the expression allows at most 18 digits, so no overflow)
        String b = m.group(13);
        long bytes = (b == null || b.isEmpty() || b.equals("-")) ? 0L : Long.parseLong(b);

        String method = null, path = request, protocol = null;
        Matcher r = requestPattern.matcher(request);
        if (r.matches()) {
            method = r.group(1);
            path = r.group(2);
            protocol = r.group(3);
        }
        StringBuilder sb = new StringBuilder(line.length() + 32);
        sb.append(m.group(1)).append(SEP).append(timestamp).append(SEP).append(logDate).append(SEP)
          .append(logHour).append(SEP).append(method == null ? NULL : method).append(SEP)
          .append(protocol == null ? NULL : protocol).append(SEP)
          .append(status).append(SEP).append(bytes).append(SEP).append(path);
        return sb.toString();
    }

    // positions of the fields in a structured record
    public static final int HOST = 0, TIMESTAMP = 1, LOG_DATE = 2, LOG_HOUR = 3, METHOD = 4,
                            PROTOCOL = 5, STATUS = 6, BYTES = 7, PATH = 8, NFIELDS = 9;

    /** Splits a structured record into its 9 fields. */
    public static String[] fields(String record) {
        String[] f = new String[NFIELDS];
        int start = 0;
        for (int i = 0; i < NFIELDS - 1; i++) {
            int end = record.indexOf(SEP, start);
            f[i] = record.substring(start, end);
            start = end + 1;
        }
        f[NFIELDS - 1] = record.substring(start);
        return f;
    }
}
