package ai.beestream.jitsql.calcite;

import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeSystemImpl;
import org.apache.calcite.sql.type.SqlTypeName;

/**
 * Calcite's type system with {@code AVG} and the division of two decimals as a {@code DOUBLE}, as jitSQL
 * computes them, rather than a decimal whose scale Calcite may cut to fit its precision (a share of two sums
 * would become 0).
 */
public final class JitsqlTypeSystem extends RelDataTypeSystemImpl {
    public static final JitsqlTypeSystem INSTANCE = new JitsqlTypeSystem();

    @Override
    public RelDataType deriveAvgAggType(RelDataTypeFactory f, RelDataType argType) {
        return f.createTypeWithNullability(f.createSqlType(SqlTypeName.DOUBLE), argType.isNullable());
    }

    @Override
    public RelDataType deriveDecimalDivideType(RelDataTypeFactory f, RelDataType a, RelDataType b) {
        if (a.getSqlTypeName() != SqlTypeName.DECIMAL && b.getSqlTypeName() != SqlTypeName.DECIMAL) {
            return null;
        }
        return f.createTypeWithNullability(f.createSqlType(SqlTypeName.DOUBLE), a.isNullable() || b.isNullable());
    }
}
