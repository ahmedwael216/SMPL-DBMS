package DB.metadata;

import java.io.Serializable;

/**
 * One row of a table's metadata.csv file.
 */
public class ColumnMetadata implements Serializable {
    private final String tableName;
    private final String columnName;
    private final String columnType;
    private final boolean clusteringKey;
    private final String indexName;
    private final String indexType;
    private final String min;
    private final String max;

    public ColumnMetadata(String tableName, String columnName, String columnType, boolean clusteringKey,
                          String indexName, String indexType, String min, String max) {
        this.tableName = tableName;
        this.columnName = columnName;
        this.columnType = columnType;
        this.clusteringKey = clusteringKey;
        this.indexName = indexName;
        this.indexType = indexType;
        this.min = min;
        this.max = max;
    }

    public String getTableName() {
        return tableName;
    }

    public String getColumnName() {
        return columnName;
    }

    public String getColumnType() {
        return columnType;
    }

    public boolean isClusteringKey() {
        return clusteringKey;
    }

    public String getIndexName() {
        return indexName;
    }

    public String getIndexType() {
        return indexType;
    }

    public String getMin() {
        return min;
    }

    public String getMax() {
        return max;
    }

    public String[] toRow() {
        return new String[]{tableName, columnName, columnType, String.valueOf(clusteringKey),
                indexName, indexType, min, max};
    }
}
