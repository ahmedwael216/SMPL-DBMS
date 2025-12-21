package DB;

import DB.types.TypeRegistry;

import java.io.Serializable;

public class Page implements Serializable, Comparable<Object> {
    private static final long serialVersionUID = 1L;
    private final DBVector<Record> records;
    private Comparable<?> minValue;
    private Comparable<?> maxValue;

    public Page() {
        records = new DBVector<>();
    }

    public DBVector<Record> getRecords() {
        return records;
    }

    public Comparable<?> getMinValue() {
        return minValue;
    }

    public Comparable<?> getMaxValue() {
        return maxValue;
    }

    public Record insertRecord(Record record) throws DBAppException {
        int index = records.binarySearch(record);
        if (index >= 0) {
            throw new DBAppException("Record already exists!");
        }
        index = -index - 1;
        records.add(index, record);
        int maxRecords = DBApp.maxRecordsCountPage;
        Record overflow = null;
        if (records.size() > maxRecords) {
            overflow = records.remove(maxRecords);
        }
        updateMinMax();
        return overflow;
    }

    public void updateRecord(Record newRecord) throws DBAppException {
        int index = binarySearchByPrimaryKey(newRecord.getPrimaryKey());
        if (index < 0) {
            throw new DBAppException("Record not found!");
        }
        records.set(index, newRecord);
        updateMinMax();
    }

    public Record findByPrimaryKey(Serializable primaryKey) {
        int index = binarySearchByPrimaryKey(primaryKey);
        return index < 0 ? null : records.get(index);
    }

    public Record deleteByPrimaryKey(Serializable primaryKey) {
        int index = binarySearchByPrimaryKey(primaryKey);
        if (index < 0) {
            return null;
        }
        Record removed = records.remove(index);
        if (!records.isEmpty()) {
            updateMinMax();
        }
        return removed;
    }

    public DBVector<Record> deleteMatching(Record query) {
        DBVector<Record> removed = new DBVector<>();
        for (int i = records.size() - 1; i >= 0; i--) {
            if (query.matches(records.get(i))) {
                removed.add(records.remove(i));
            }
        }
        if (!records.isEmpty()) {
            updateMinMax();
        }
        return removed;
    }

    public int deleteLinear(Record record) {
        return deleteMatching(record).size();
    }

    public int deleteRecord(Record record) throws DBAppException {
        Record removed = deleteByPrimaryKey(record.getPrimaryKey());
        if (removed == null) {
            throw new DBAppException("Record not found!");
        }
        return 1;
    }

    private int binarySearchByPrimaryKey(Serializable primaryKey) {
        if (primaryKey == null) {
            return -1;
        }
        int low = 0;
        int high = records.size() - 1;
        while (low <= high) {
            int mid = (low + high) >>> 1;
            Record midRecord = records.get(mid);
            @SuppressWarnings("unchecked")
            Comparable<Object> midKey = (Comparable<Object>) midRecord.getPrimaryKey();
            @SuppressWarnings("unchecked")
            Comparable<Object> key = (Comparable<Object>) primaryKey;
            int cmp = midKey.compareTo(key);
            if (cmp < 0) {
                low = mid + 1;
            } else if (cmp > 0) {
                high = mid - 1;
            } else {
                return mid;
            }
        }
        return -1;
    }

    public void updateMinMax() {
        if (records.isEmpty()) {
            minValue = null;
            maxValue = null;
            return;
        }
        this.minValue = (Comparable<?>) this.records.get(0).getPrimaryKey();
        this.maxValue = (Comparable<?>) this.records.get(records.size() - 1).getPrimaryKey();
    }

    @Override
    public int compareTo(Object other) {
        Comparable<Object> value = asComparable(other);
        if (value.compareTo(asComparable(maxValue)) <= 0 && value.compareTo(asComparable(minValue)) >= 0) {
            return 0;
        }
        if (value.compareTo(asComparable(maxValue)) > 0) {
            return 1;
        }
        return -1;
    }

    @SuppressWarnings("unchecked")
    private Comparable<Object> asComparable(Object value) {
        return (Comparable<Object>) value;
    }

    @Override
    public String toString() {
        return records.toString() + " " + minValue + " " + maxValue;
    }

    public boolean isEmpty() {
        return records.isEmpty();
    }

    public String printWithLength(int[] max) {
        StringBuilder builder = new StringBuilder();
        for (Record record : records) {
            for (int i = 0; i < record.getDBVector().size(); i++) {
                Object column = record.getDBVector().get(i);
                StringBuilder element = new StringBuilder(TypeRegistry.format(column));
                while (element.length() < max[i]) {
                    element.append(" ");
                }
                builder.append(element);
                if (i != record.getDBVector().size() - 1) {
                    builder.append("│");
                }
            }
            builder.append("\n");
        }
        return builder.toString();
    }
}
