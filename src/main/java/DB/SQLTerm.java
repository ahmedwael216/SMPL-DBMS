package DB;

import java.io.Serializable;

public class SQLTerm {
    String _strTableName;
    String _strColumnName;
    String _strOperator;
    Object _objValue;

    public SQLTerm() {
    }

    public String getTableName() {
        return _strTableName;
    }

    public void setTableName(String tableName) {
        this._strTableName = tableName;
    }

    public String getColumnName() {
        return _strColumnName;
    }

    public void setColumnName(String columnName) {
        this._strColumnName = columnName;
    }

    public String getOperator() {
        return _strOperator;
    }

    public void setOperator(String operator) {
        this._strOperator = operator;
    }

    public Object getValue() {
        return _objValue;
    }

    public void setValue(Object value) {
        this._objValue = value;
    }

    @Override
    public String toString() {
        return "SQLTerm{" +
                "TableName:" + _strTableName +
                ", ColumnName:" + _strColumnName +
                ", Operator:" + _strOperator +
                ", objValue:" + _objValue +
                '}';
    }
}
