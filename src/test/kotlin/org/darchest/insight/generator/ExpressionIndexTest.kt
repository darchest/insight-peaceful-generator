package org.darchest.insight.generator

import kotlin.test.Test
import kotlin.test.assertEquals

class ExpressionIndexTest {
    @Test
    fun `index DDL distinguishes column names from expressions`() {
        val index = IndexDescriptor(
            name = "mixed_idx",
            unique = true,
            columns = listOf(
                IndexColumnDescriptor("display\"name", 1, true),
                IndexColumnDescriptor("LOWER(\"login\")", 2, true, isExpression = true),
            ),
        )

        assertEquals(
            "CREATE UNIQUE INDEX IF NOT EXISTS \"mixed_idx\" ON \"users\" (\"display\"\"name\", (LOWER(\"login\")));",
            SchemaDdl.createIndexSql("users", index),
        )
    }
}
