package DB;

import DB.types.TypeRegistry;

import java.io.Serializable;
import java.util.Hashtable;
import java.util.Objects;

public class Record implements Cloneable, Comparable<Record>, Serializable {
    private static final long serialVersionUID = 1L;
    private DBVector<Serializable> tupleRow;

    public Record(String clusteringKey, Hashtable<String, String> schema) {
        tupleRow = new DBVector<>();
        tupleRow.add(emptyInstanceFromClass(schema.get(clusteringKey)));
        for (String fieldName : schema.keySet()) {
            if (!fieldName.equals(clusteringKey)) {
                tupleRow.add(emptyInstanceFromClass(schema.get(fieldName)));
            }
        }
    }

    public Record(DBVector<Serializable> schema) {
        tupleRow = schema;
    }

    @SuppressWarnings("rawtypes")
    public DBVector getDBVector() {
        return tupleRow;
    }

    private DBVector<Serializable> getTupleRow() {
        return tupleRow;
    }

    public Serializable getItem(int index) {
        return tupleRow.get(index);
    }

    public Serializable getPrimaryKey() {
        return this.getItem(0);
    }

    public Serializable setItem(int index, Serializable value) {
        return tupleRow.set(index, value);
    }

    public static Serializable emptyInstanceFromClass(String className) {
        switch (TypeRegistry.normalize(className)) {
            case TypeRegistry.INTEGER:
                return 0;
            case TypeRegistry.DOUBLE:
                return 0.0;
            case TypeRegistry.DATE:
                return new java.util.Date();
            case TypeRegistry.STRING:
                return "";
            default:
                return new Serializable() {
                    private static final long serialVersionUID = 1L;
                };
        }
    }

    @Override
    protected Object clone() throws CloneNotSupportedException {
        @SuppressWarnings("unchecked")
        DBVector<Serializable> schema = (DBVector<Serializable>) this.getTupleRow().clone();
        return new Record(schema);
    }

    /**
     * Checks whether a stored record matches this (possibly partial) query record.
     * A {@code null} field in this record acts as a wildcard.
     */
    public boolean matches(Record stored) {
        for (int i = 0; i < this.tupleRow.size(); i++) {
            Serializable expected = this.getItem(i);
            if (expected == null) {
                continue;
            }
            Serializable actual = stored.getItem(i);
            if (actual == null || !expected.equals(actual)) {
                return false;
            }
        }
        return true;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof Record)) {
            return false;
        }
        Record record = (Record) other;
        if (record.tupleRow.size() != this.tupleRow.size()) {
            return false;
        }
        for (int i = 0; i < this.tupleRow.size(); i++) {
            if (!Objects.equals(this.getItem(i), record.getItem(i))) {
                return false;
            }
        }
        return true;
    }

    @Override
    public int hashCode() {
        return tupleRow.hashCode();
    }

    @Override
    public String toString() {
        StringBuilder builder = new StringBuilder();
        for (Serializable column : this.tupleRow) {
            if (column == null) {
                builder.append("null").append("| ");
            } else {
                builder.append(column.toString()).append("| ");
            }
        }
        return builder.toString();
    }

    @Override
    public int compareTo(Record other) {
        @SuppressWarnings("unchecked")
        Comparable<Object> mine = (Comparable<Object>) this.getItem(0);
        return mine.compareTo(other.getItem(0));
    }
}
