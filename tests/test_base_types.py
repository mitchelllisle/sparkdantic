from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Annotated, Dict, List, Literal, Optional
from uuid import UUID

from pydantic import Field, HttpUrl, SecretBytes, SecretStr, condecimal
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    DateType,
    DayTimeIntervalType,
    DecimalType,
    DoubleType,
    IntegerType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from sparkdantic import SparkModel


def test_base_type_fields(spark: SparkSession):
    class BaseTypeModel(SparkModel):
        a: int
        b: float
        c: str
        d: bool
        e: bytes
        f: Decimal
        y: date
        cc: datetime
        gg: timedelta
        hh: DoubleType
        ii: SecretBytes
        jj: SecretStr
        x: str = Field(alias='_x')
        uuid: UUID
        url: HttpUrl

    expected_schema = StructType(
        [
            StructField('a', IntegerType(), False),
            StructField('b', DoubleType(), False),
            StructField('c', StringType(), False),
            StructField('d', BooleanType(), False),
            StructField('e', BinaryType(), False),
            StructField('f', DecimalType(10, 0), False),
            StructField('y', DateType(), False),
            StructField('cc', TimestampType(), False),
            StructField('gg', DayTimeIntervalType(0, 3), False),
            StructField('hh', DoubleType(), False),
            StructField('ii', BinaryType(), False),
            StructField('jj', StringType(), False),
            StructField('_x', StringType(), False),
            StructField('uuid', StringType(), False),
            StructField('url', StringType(), False),
        ]
    )

    actual_schema = BaseTypeModel.model_spark_schema(by_alias=True)
    assert actual_schema == expected_schema

    df = spark.createDataFrame([], schema=actual_schema)
    ddl_schema = BaseTypeModel.model_ddl_spark_schema()
    assert ddl_schema == df._jdf.schema().toDDL()


def test_literal_fields():
    class ParentModel(SparkModel):
        a: Literal['yes', 'no']

    class ChildModel(ParentModel):
        b: Optional[Literal['yes', 'no']]

    expected_schema = StructType(
        [
            StructField('a', StringType(), False),
            StructField('b', StringType(), True),
        ]
    )

    actual_schema = ChildModel.model_spark_schema()
    assert actual_schema == expected_schema


def test_annotated_fields():
    class AnnotatedModel(SparkModel):
        optional_field: Optional[Annotated[int, Field(lt=1, gt=10)]]
        required_field: Annotated[int, Field(lt=1, gt=10)]

    expected_schema = StructType(
        [
            StructField('optional_field', IntegerType(), True),
            StructField('required_field', IntegerType(), False),
        ]
    )

    actual_schema = AnnotatedModel.model_spark_schema()
    assert actual_schema == expected_schema


def test_decimal_fields():
    class DecimalModel(SparkModel):
        a: Decimal
        b: Decimal = Field(decimal_places=2)
        c: Decimal = Field(decimal_places=2, max_digits=5)

    expected_schema = StructType(
        [
            StructField('a', DecimalType(10, 0), False),
            StructField('b', DecimalType(10, 2), False),
            StructField('c', DecimalType(5, 2), False),
        ]
    )

    actual_schema = DecimalModel.model_spark_schema()
    assert actual_schema == expected_schema


def test_nested_decimal_fields():
    Price = Annotated[Decimal, Field(max_digits=12, decimal_places=4)]

    class NestedDecimalModel(SparkModel):
        optional: Optional[Price]
        array: List[Price]
        optional_array: Optional[List[Price]]
        nested_array: List[List[Price]]
        optional_element: List[Optional[Price]]
        annotated_optional_element: List[Annotated[Optional[Price], Field(description='x')]]
        constrained: List[condecimal(max_digits=12, decimal_places=4)]
        only_places: List[Annotated[Decimal, Field(decimal_places=2)]]
        map: Dict[str, Price]

    price = DecimalType(12, 4)
    expected_schema = StructType(
        [
            StructField('optional', price, True),
            StructField('array', ArrayType(price, False), False),
            StructField('optional_array', ArrayType(price, False), True),
            StructField('nested_array', ArrayType(ArrayType(price, False), False), False),
            StructField('optional_element', ArrayType(price, True), False),
            StructField('annotated_optional_element', ArrayType(price, True), False),
            StructField('constrained', ArrayType(price, False), False),
            StructField('only_places', ArrayType(DecimalType(10, 2), False), False),
            StructField('map', MapType(StringType(), price, False), False),
        ]
    )

    assert NestedDecimalModel.model_spark_schema() == expected_schema


def test_decimal_field_with_other_constraints():
    class DecimalModel(SparkModel):
        before: Annotated[Decimal, Field(gt=0), Field(max_digits=12, decimal_places=4)]
        after: Annotated[Decimal, Field(max_digits=12, decimal_places=4), Field(gt=0)]

    expected_schema = StructType(
        [
            StructField('before', DecimalType(12, 4), False),
            StructField('after', DecimalType(12, 4), False),
        ]
    )

    assert DecimalModel.model_spark_schema() == expected_schema


def test_annotated_complex_elements():
    class Child(SparkModel):
        a: int

    class AnnotatedModel(SparkModel):
        models: List[Annotated[Child, Field(description='x')]]
        arrays: List[Annotated[List[int], Field(min_length=1)]]

    child = StructType([StructField('a', IntegerType(), False)])
    expected_schema = StructType(
        [
            StructField('models', ArrayType(child, False), False),
            StructField('arrays', ArrayType(ArrayType(IntegerType(), False), False), False),
        ]
    )

    assert AnnotatedModel.model_spark_schema() == expected_schema
