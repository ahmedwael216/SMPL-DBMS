package DB.query;

import DB.DBVector;
import DB.Record;

import java.util.HashSet;

public final class SetOperations {
    private SetOperations() {
    }

    public static DBVector<Record> and(DBVector<Record> first, DBVector<Record> second) {
        HashSet<Record> lookup = new HashSet<>(first);
        DBVector<Record> result = new DBVector<>();
        HashSet<Record> added = new HashSet<>();
        for (Record record : second) {
            if (lookup.contains(record) && added.add(record)) {
                result.add(record);
            }
        }
        return result;
    }

    public static DBVector<Record> or(DBVector<Record> first, DBVector<Record> second) {
        HashSet<Record> unique = new java.util.LinkedHashSet<>();
        unique.addAll(first);
        unique.addAll(second);
        DBVector<Record> result = new DBVector<>();
        result.addAll(unique);
        return result;
    }

    public static DBVector<Record> xor(DBVector<Record> first, DBVector<Record> second) {
        java.util.LinkedHashSet<Record> result = new java.util.LinkedHashSet<>(first);
        for (Record record : second) {
            if (!result.remove(record)) {
                result.add(record);
            }
        }
        DBVector<Record> vector = new DBVector<>();
        vector.addAll(result);
        return vector;
    }

    public static DBVector<Record> apply(String operator, DBVector<Record> first, DBVector<Record> second) {
        if (first == null) {
            return second;
        }
        if (second == null) {
            return first;
        }
        switch (operator.toUpperCase()) {
            case "AND":
                return and(first, second);
            case "OR":
                return or(first, second);
            case "XOR":
                return xor(first, second);
            default:
                throw new IllegalArgumentException("Unknown operator: " + operator);
        }
    }
}
