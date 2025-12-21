package DB.metadata;

import com.opencsv.CSVReader;
import com.opencsv.CSVWriter;

import java.io.File;
import java.io.FileReader;
import java.io.FileWriter;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Reads and writes a table's {@code metadata.csv} using OpenCSV instead of
 * ad-hoc string splitting.
 */
public class MetadataTable {
    private static final String[] HEADER = {
            "TableName", "ColumnName", "ColumnType", "ClusteringKey",
            "IndexName", "IndexType", "min", "max"
    };

    private final Map<String, ColumnMetadata> columns = new LinkedHashMap<>();

    public static MetadataTable fromSchema(String tableName,
                                           String clusteringKey,
                                           Map<String, String> columnTypes,
                                           Map<String, String> mins,
                                           Map<String, String> maxs) {
        MetadataTable table = new MetadataTable();
        table.columns.put(clusteringKey, new ColumnMetadata(
                tableName, clusteringKey, columnTypes.get(clusteringKey), true,
                "null", "null", mins.get(clusteringKey), maxs.get(clusteringKey)));
        for (String column : columnTypes.keySet()) {
            if (!column.equals(clusteringKey)) {
                table.columns.put(column, new ColumnMetadata(
                        tableName, column, columnTypes.get(column), false,
                        "null", "null", mins.get(column), maxs.get(column)));
            }
        }
        return table;
    }

    public static MetadataTable load(File file) throws IOException {
        MetadataTable metadataTable = new MetadataTable();
        try (CSVReader reader = new CSVReader(new FileReader(file))) {
            List<String[]> rows = reader.readAll();
            boolean first = true;
            for (String[] row : rows) {
                if (first) {
                    first = false;
                    continue;
                }
                if (row.length < 8) {
                    continue;
                }
                ColumnMetadata metadata = new ColumnMetadata(
                        row[0], row[1], row[2], Boolean.parseBoolean(row[3]),
                        row[4], row[5], row[6], row[7]);
                metadataTable.columns.put(metadata.getColumnName(), metadata);
            }
        }
        return metadataTable;
    }

    public void save(File file) throws IOException {
        File parent = file.getParentFile();
        if (parent != null && !parent.exists()) {
            parent.mkdirs();
        }
        try (CSVWriter writer = new CSVWriter(new FileWriter(file))) {
            writer.writeNext(HEADER);
            for (ColumnMetadata metadata : columns.values()) {
                writer.writeNext(metadata.toRow());
            }
        }
    }

    public ColumnMetadata getColumn(String name) {
        return columns.get(name);
    }

    public List<ColumnMetadata> getColumns() {
        return new ArrayList<>(columns.values());
    }

    public String getColumnType(String name) {
        ColumnMetadata metadata = columns.get(name);
        return metadata == null ? null : metadata.getColumnType();
    }

    public String[] getMinMax(String name) {
        ColumnMetadata metadata = columns.get(name);
        if (metadata == null) {
            return null;
        }
        return new String[]{metadata.getMin(), metadata.getMax()};
    }
}
