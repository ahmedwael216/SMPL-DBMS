package DB.types;

import DB.DBAppException;

import java.io.Serializable;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.util.Date;

/**
 * Central registry for the supported column types. All string-to-value parsing,
 * validation, defaults and range arithmetic lives here so that the rest of the
 * engine never repeats type switches.
 */
public final class TypeRegistry {
    public static final String INTEGER = "java.lang.Integer";
    public static final String DOUBLE = "java.lang.Double";
    public static final String STRING = "java.lang.String";
    public static final String DATE = "java.util.Date";

    private static final DateTimeFormatter DATE_FORMAT =
            DateTimeFormatter.ofPattern("uuuu-MM-dd").withResolverStyle(ResolverStyle.STRICT);

    private TypeRegistry() {
    }

    public static String normalize(String type) {
        if (type == null) {
            throw new IllegalArgumentException("type must not be null");
        }
        String lower = type.toLowerCase();
        if (lower.equals("int") || lower.equals("integer") || lower.equals(INTEGER.toLowerCase())) {
            return INTEGER;
        }
        if (lower.equals("double") || lower.equals(DOUBLE.toLowerCase())) {
            return DOUBLE;
        }
        if (lower.equals("date") || lower.equals(DATE.toLowerCase())) {
            return DATE;
        }
        if (lower.startsWith("varchar") || lower.equals("string") || lower.equals(STRING.toLowerCase())) {
            return STRING;
        }
        return type;
    }

    public static boolean isValid(String type, String value) {
        if (value == null) {
            return false;
        }
        try {
            parse(type, value);
            return true;
        } catch (RuntimeException e) {
            return false;
        }
    }

    /**
     * Parses a textual value into the canonical Java type for {@code type}.
     * String values are returned as-is (callers strip SQL quotes first).
     */
    public static Comparable<?> parse(String type, String value) {
        switch (normalize(type)) {
            case INTEGER:
                return Integer.parseInt(value.trim());
            case DOUBLE:
                return Double.parseDouble(value.trim());
            case DATE:
                return parseDate(value.trim());
            case STRING:
                return value;
            default:
                throw new IllegalArgumentException("Unsupported type: " + type);
        }
    }

    public static Date parseDate(String value) {
        LocalDate localDate = LocalDate.parse(value, DATE_FORMAT);
        return Date.from(localDate.atStartOfDay(ZoneId.systemDefault()).toInstant());
    }

    public static String format(Object value) {
        if (value == null) {
            return "null";
        }
        if (value instanceof Date) {
            LocalDate localDate = ((Date) value).toInstant().atZone(ZoneId.systemDefault()).toLocalDate();
            return localDate.format(DATE_FORMAT);
        }
        return value.toString();
    }

    public static Serializable defaultValue(String type) {
        switch (normalize(type)) {
            case INTEGER:
                return 0;
            case DOUBLE:
                return 0.0;
            case DATE:
                return new Date();
            case STRING:
                return "";
            default:
                throw new IllegalArgumentException("Unsupported type: " + type);
        }
    }

    public static boolean isInstanceOf(String type, Object value) {
        if (value == null) {
            return true;
        }
        switch (normalize(type)) {
            case INTEGER:
                return value instanceof Integer;
            case DOUBLE:
                return value instanceof Double;
            case DATE:
                return value instanceof Date;
            case STRING:
                return value instanceof String;
            default:
                return false;
        }
    }

    public static Comparable<?>[] parseMinMax(String type, String min, String max) {
        return new Comparable<?>[]{(Comparable<?>) parse(type, min), (Comparable<?>) parse(type, max)};
    }

    public static boolean withinRange(String type, String min, String max, Object value) {
        if (value == null) {
            return true;
        }
        if (!isInstanceOf(type, value)) {
            return false;
        }
        @SuppressWarnings("unchecked")
        Comparable<Object> minVal = (Comparable<Object>) parse(type, min);
        @SuppressWarnings("unchecked")
        Comparable<Object> maxVal = (Comparable<Object>) parse(type, max);
        @SuppressWarnings("unchecked")
        Comparable<Object> val = (Comparable<Object>) value;
        return minVal.compareTo(val) <= 0 && maxVal.compareTo(val) >= 0;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    public static Comparable midpoint(Comparable min, Comparable max) {
        if (min instanceof Integer) {
            int lo = (Integer) min;
            int hi = (Integer) max;
            return lo + (hi - lo) / 2;
        }
        if (min instanceof Double) {
            double lo = (Double) min;
            double hi = (Double) max;
            return lo + (hi - lo) / 2.0;
        }
        if (min instanceof Date) {
            long mid = ((Date) min).getTime() + (((Date) max).getTime() - ((Date) min).getTime()) / 2;
            return new Date(mid);
        }
        if (min instanceof String) {
            return midpointString((String) min, (String) max);
        }
        throw new IllegalArgumentException("Unsupported comparable type: " + min.getClass());
    }

    private static String midpointString(String start, String end) {
        if (start.compareTo(end) >= 0) {
            return start;
        }
        int prefix = 0;
        int common = Math.min(start.length(), end.length());
        while (prefix < common && start.charAt(prefix) == end.charAt(prefix)) {
            prefix++;
        }
        if (prefix == start.length()) {
            if (end.length() > prefix + 1) {
                return end.substring(0, end.length() - 1);
            }
            char next = end.charAt(prefix);
            if (next == 0) {
                return start;
            }
            return start + String.valueOf((char) (next / 2));
        }
        char low = start.charAt(prefix);
        char high = end.charAt(prefix);
        if (high - low > 1) {
            return start.substring(0, prefix) + (char) ((low + high) / 2);
        }
        return start + "耀";
    }

    public static String sqlMinValue(String sqlType) {
        String lower = sqlType.toLowerCase();
        if (lower.equals("int")) {
            return Integer.MIN_VALUE + "";
        }
        if (lower.equals("double")) {
            return Double.MIN_VALUE + "";
        }
        if (lower.equals("date")) {
            return "1970-01-01";
        }
        return " ";
    }

    public static String sqlMaxValue(String sqlType) throws DBAppException {
        String lower = sqlType.toLowerCase();
        if (lower.equals("int")) {
            return Integer.MAX_VALUE + "";
        }
        if (lower.equals("double")) {
            return Double.MAX_VALUE + "";
        }
        if (lower.equals("date")) {
            return "2025-01-01";
        }
        int start = lower.indexOf('(');
        int end = lower.indexOf(')');
        if (start < 0 || end <= start + 1) {
            throw new DBAppException("Invalid varchar type: " + sqlType);
        }
        int length = Integer.parseInt(lower.substring(start + 1, end).trim());
        return "~".repeat(length);
    }
}
