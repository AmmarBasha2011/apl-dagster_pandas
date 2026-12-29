Last updated: 2026-12-04

# مكتبة dagster_pandas للغة APL

مكتبة dagster_pandas للغة APL. كلمات عربية للغة APL تلف حزمة Python الحقيقية `dagster_pandas`.

## التثبيت

```
عمار مكتبة تحميل dagster_pandas
```

أو من داخل مشروعك:

```apl
استورد dagster_pandas
```

## الاستخدام

المكتبة بتلف حزمة Python اسمها `dagster_pandas`، فلازم تكون متسطبة:

```
pip install dagster-pandas
```

## الكلمات اللي بتضيفها

**75 عنصراً عربياً** (الدوال: 73، الثوابت: 2).

| الكلمة | تقابل في Python | النوع |
|---|---|---|
| `داجستير_بانداس_بيانات_فرام_إنشاء_تابل_ستشيما_ميتاداتا_فروم_داتافرام` | `dagster_pandas.data_frame.create_table_schema_metadata_from_dataframe` | دالة |
| `داجستير_بانداس_بيانات_فرام_إنشاء_داجستير_بانداس_داتافرام_ديسكريبتيون` | `dagster_pandas.data_frame.create_dagster_pandas_dataframe_description` | دالة |
| `داجستير_بانداس_بيانات_فرام_إنشاء_داجستير_بانداس_داتافرام_نوع` | `dagster_pandas.data_frame.create_dagster_pandas_dataframe_type` | دالة |
| `داجستير_بانداس_بيانات_فرام_إنشاء_ستروكتوريد_داتافرام_نوع` | `dagster_pandas.data_frame.create_structured_dataframe_type` | دالة |
| `داجستير_بانداس_بيانات_فرام_دف_نوع_تشيك` | `dagster_pandas.data_frame.df_type_check` | دالة |
| `داجستير_بانداس_فاليداتيون_بانداس_كولومن` | `dagster_pandas.validation.PandasColumn` | دالة |
| `داجستير_بانداس_فاليداتيون_بانداس_كولومن_بولين_كولومن` | `dagster_pandas.validation.PandasColumn.boolean_column` | دالة |
| `داجستير_بانداس_فاليداتيون_بانداس_كولومن_تاريخ_ووقت_كولومن` | `dagster_pandas.validation.PandasColumn.datetime_column` | دالة |
| `داجستير_بانداس_فاليداتيون_بانداس_كولومن_عشري_كولومن` | `dagster_pandas.validation.PandasColumn.float_column` | دالة |
| `داجستير_بانداس_فاليداتيون_بانداس_كولومن_فاليدات` | `dagster_pandas.validation.PandasColumn.validate` | دالة |
| `داجستير_بانداس_فاليداتيون_بانداس_كولومن_كاتيجوريكال_كولومن` | `dagster_pandas.validation.PandasColumn.categorical_column` | دالة |
| `داجستير_بانداس_فاليداتيون_بانداس_كولومن_نص_كولومن` | `dagster_pandas.validation.PandasColumn.string_column` | دالة |
| `داجستير_بانداس_فاليداتيون_بانداس_كولومن_نوميريك_كولومن` | `dagster_pandas.validation.PandasColumn.numeric_column` | دالة |
| `داجستير_بانداس_فاليداتيون_بانداس_كولومن_يكسيستس` | `dagster_pandas.validation.PandasColumn.exists` | دالة |
| `داجستير_بانداس_فاليداتيون_بانداس_كولومن_ينتيجير_كولومن` | `dagster_pandas.validation.PandasColumn.integer_column` | دالة |
| `داجستير_بانداس_فاليداتيون_فاليدات_كونسترينتس` | `dagster_pandas.validation.validate_constraints` | دالة |
| `داجستير_بانداس_كونسترينتس_أدنى_قيمة_كولومن_كونسترينت` | `dagster_pandas.constraints.MinValueColumnConstraint` | دالة |
| `داجستير_بانداس_كونسترينتس_أدنى_قيمة_كولومن_كونسترينت_فاليدات` | `dagster_pandas.constraints.MinValueColumnConstraint.validate` | دالة |
| `داجستير_بانداس_كونسترينتس_أقصى_قيمة_كولومن_كونسترينت` | `dagster_pandas.constraints.MaxValueColumnConstraint` | دالة |
| `داجستير_بانداس_كونسترينتس_أقصى_قيمة_كولومن_كونسترينت_فاليدات` | `dagster_pandas.constraints.MaxValueColumnConstraint.validate` | دالة |
| `داجستير_بانداس_كونسترينتس_ابلي_يجنور_ميسينج_بيانات_إلى_ماسك` | `dagster_pandas.constraints.apply_ignore_missing_data_to_mask` | دالة |
| `داجستير_بانداس_كونسترينتس_بيانات_فرام_كونسترينت` | `dagster_pandas.constraints.DataFrameConstraint` | دالة |
| `داجستير_بانداس_كونسترينتس_بيانات_فرام_كونسترينت_فاليدات` | `dagster_pandas.constraints.DataFrameConstraint.validate` | دالة |
| `داجستير_بانداس_كونسترينتس_بيانات_فرام_كونسترينت_فيولاتيون_استثناء` | `dagster_pandas.constraints.DataFrameConstraintViolationException` | دالة |
| `داجستير_بانداس_كونسترينتس_بيانات_فرام_ويث_ميتاداتا_استثناء` | `dagster_pandas.constraints.DataFrameWithMetadataException` | دالة |
| `داجستير_بانداس_كونسترينتس_دتيب_ين_ضبط_فاليداتيون_فاكتوري` | `dagster_pandas.constraints.dtype_in_set_validation_factory` | دالة |
| `داجستير_بانداس_كونسترينتس_رو_عدد_كونسترينت` | `dagster_pandas.constraints.RowCountConstraint` | دالة |
| `داجستير_بانداس_كونسترينتس_رو_عدد_كونسترينت_فاليدات` | `dagster_pandas.constraints.RowCountConstraint.validate` | دالة |
| `داجستير_بانداس_كونسترينتس_صارم_كولومنس_كونسترينت` | `dagster_pandas.constraints.StrictColumnsConstraint` | دالة |
| `داجستير_بانداس_كونسترينتس_صارم_كولومنس_كونسترينت_فاليدات` | `dagster_pandas.constraints.StrictColumnsConstraint.validate` | دالة |
| `داجستير_بانداس_كونسترينتس_صارم_كولومنس_ويث_ميتاداتا` | `dagster_pandas.constraints.StrictColumnsWithMetadata` | دالة |
| `داجستير_بانداس_كونسترينتس_فريد_كولومن_كونسترينت` | `dagster_pandas.constraints.UniqueColumnConstraint` | دالة |
| `داجستير_بانداس_كونسترينتس_فريد_كولومن_كونسترينت_فاليدات` | `dagster_pandas.constraints.UniqueColumnConstraint.validate` | دالة |
| `داجستير_بانداس_كونسترينتس_كاتيجوريكال_كولومن_فاليداتور_فاكتوري` | `dagster_pandas.constraints.categorical_column_validator_factory` | دالة |
| `داجستير_بانداس_كونسترينتس_كاتيجوريكال_كولومن_كونسترينت` | `dagster_pandas.constraints.CategoricalColumnConstraint` | دالة |
| `داجستير_بانداس_كونسترينتس_كاتيجوريكال_كولومن_كونسترينت_فاليدات` | `dagster_pandas.constraints.CategoricalColumnConstraint.validate` | دالة |
| `داجستير_بانداس_كونسترينتس_كل_فريد_فاليداتور` | `dagster_pandas.constraints.all_unique_validator` | دالة |
| `داجستير_بانداس_كونسترينتس_كولومن_D_نوع_فن_كونسترينت` | `dagster_pandas.constraints.ColumnDTypeFnConstraint` | دالة |
| `داجستير_بانداس_كونسترينتس_كولومن_D_نوع_فن_كونسترينت_فاليدات` | `dagster_pandas.constraints.ColumnDTypeFnConstraint.validate` | دالة |
| `داجستير_بانداس_كونسترينتس_كولومن_D_نوع_ين_ضبط_كونسترينت` | `dagster_pandas.constraints.ColumnDTypeInSetConstraint` | دالة |
| `داجستير_بانداس_كونسترينتس_كولومن_D_نوع_ين_ضبط_كونسترينت_فاليدات` | `dagster_pandas.constraints.ColumnDTypeInSetConstraint.validate` | دالة |
| `داجستير_بانداس_كونسترينتس_كولومن_اجريجات_كونسترينت_ويث_ميتاداتا` | `dagster_pandas.constraints.ColumnAggregateConstraintWithMetadata` | دالة |
| `داجستير_بانداس_كونسترينتس_كولومن_اجريجات_كونسترينت_ويث_ميتاداتا_فاليدات` | `dagster_pandas.constraints.ColumnAggregateConstraintWithMetadata.validate` | دالة |
| `داجستير_بانداس_كونسترينتس_كولومن_كونسترينت` | `dagster_pandas.constraints.ColumnConstraint` | دالة |
| `داجستير_بانداس_كونسترينتس_كولومن_كونسترينت_جلب_وفيندينج_رو_أزواج` | `dagster_pandas.constraints.ColumnConstraint.get_offending_row_pairs` | دالة |
| `داجستير_بانداس_كونسترينتس_كولومن_كونسترينت_فاليدات` | `dagster_pandas.constraints.ColumnConstraint.validate` | دالة |
| `داجستير_بانداس_كونسترينتس_كولومن_كونسترينت_فيولاتيون_استثناء` | `dagster_pandas.constraints.ColumnConstraintViolationException` | دالة |
| `داجستير_بانداس_كونسترينتس_كولومن_كونسترينت_فيولاتيون_استثناء_كونستروكت_ميساج` | `dagster_pandas.constraints.ColumnConstraintViolationException.construct_message` | دالة |
| `داجستير_بانداس_كونسترينتس_كولومن_كونسترينت_ويث_ميتاداتا` | `dagster_pandas.constraints.ColumnConstraintWithMetadata` | دالة |
| `داجستير_بانداس_كونسترينتس_كولومن_كونسترينت_ويث_ميتاداتا_فاليدات` | `dagster_pandas.constraints.ColumnConstraintWithMetadata.validate` | دالة |
| `داجستير_بانداس_كونسترينتس_كولومن_مدى_فاليداتيون_فاكتوري` | `dagster_pandas.constraints.column_range_validation_factory` | دالة |
| `داجستير_بانداس_كونسترينتس_كولومن_مدى_كونسترينت_ويث_ميتاداتا` | `dagster_pandas.constraints.ColumnRangeConstraintWithMetadata` | دالة |
| `داجستير_بانداس_كونسترينتس_كولومن_مدى_كونسترينت_ويث_ميتاداتا_فاليدات` | `dagster_pandas.constraints.ColumnRangeConstraintWithMetadata.validate` | دالة |
| `داجستير_بانداس_كونسترينتس_كولومن_ويث_ميتاداتا_استثناء` | `dagster_pandas.constraints.ColumnWithMetadataException` | دالة |
| `داجستير_بانداس_كونسترينتس_كونسترينت` | `dagster_pandas.constraints.Constraint` | دالة |
| `داجستير_بانداس_كونسترينتس_كونسترينت_فيولاتيون_استثناء` | `dagster_pandas.constraints.ConstraintViolationException` | دالة |
| `داجستير_بانداس_كونسترينتس_كونسترينت_ويث_ميتاداتا` | `dagster_pandas.constraints.ConstraintWithMetadata` | دالة |
| `داجستير_بانداس_كونسترينتس_كونسترينت_ويث_ميتاداتا_اس_داجستير_نوع` | `dagster_pandas.constraints.ConstraintWithMetadata.as_dagster_type` | دالة |
| `داجستير_بانداس_كونسترينتس_كونسترينت_ويث_ميتاداتا_استثناء` | `dagster_pandas.constraints.ConstraintWithMetadataException` | دالة |
| `داجستير_بانداس_كونسترينتس_كونسترينت_ويث_ميتاداتا_استثناء_ريتورن_اس_تيبيتشيك` | `dagster_pandas.constraints.ConstraintWithMetadataException.return_as_typecheck` | دالة |
| `داجستير_بانداس_كونسترينتس_كونسترينت_ويث_ميتاداتا_استثناء_كونفيرت_إلى_ميتاداتا` | `dagster_pandas.constraints.ConstraintWithMetadataException.convert_to_metadata` | دالة |
| `داجستير_بانداس_كونسترينتس_كونسترينت_ويث_ميتاداتا_استثناء_نورماليز_ميتاداتا_جسون_قيمة` | `dagster_pandas.constraints.ConstraintWithMetadataException.normalize_metadata_json_value` | دالة |
| `داجستير_بانداس_كونسترينتس_كونسترينت_ويث_ميتاداتا_فاليدات` | `dagster_pandas.constraints.ConstraintWithMetadata.validate` | دالة |
| `داجستير_بانداس_كونسترينتس_مولتي_اجريجات_كونسترينت_ويث_ميتاداتا` | `dagster_pandas.constraints.MultiAggregateConstraintWithMetadata` | دالة |
| `داجستير_بانداس_كونسترينتس_مولتي_كولومن_كونسترينت_ويث_ميتاداتا` | `dagster_pandas.constraints.MultiColumnConstraintWithMetadata` | دالة |
| `داجستير_بانداس_كونسترينتس_مولتي_كولومن_كونسترينت_ويث_ميتاداتا_فاليدات` | `dagster_pandas.constraints.MultiColumnConstraintWithMetadata.validate` | دالة |
| `داجستير_بانداس_كونسترينتس_مولتي_كونسترينت_ويث_ميتاداتا` | `dagster_pandas.constraints.MultiConstraintWithMetadata` | دالة |
| `داجستير_بانداس_كونسترينتس_نون_نول_فاليداتيون` | `dagster_pandas.constraints.non_null_validation` | دالة |
| `داجستير_بانداس_كونسترينتس_نون_نولابل_كولومن_كونسترينت` | `dagster_pandas.constraints.NonNullableColumnConstraint` | دالة |
| `داجستير_بانداس_كونسترينتس_نون_نولابل_كولومن_كونسترينت_فاليدات` | `dagster_pandas.constraints.NonNullableColumnConstraint.validate` | دالة |
| `داجستير_بانداس_كونسترينتس_نونول` | `dagster_pandas.constraints.nonnull` | دالة |
| `داجستير_بانداس_كونسترينتس_ين_مدى_كولومن_كونسترينت` | `dagster_pandas.constraints.InRangeColumnConstraint` | دالة |
| `داجستير_بانداس_كونسترينتس_ين_مدى_كولومن_كونسترينت_فاليدات` | `dagster_pandas.constraints.InRangeColumnConstraint.validate` | دالة |
| `داجستير_بانداس_بيانات_فرام_كونسترينت_ميتاداتا_KEY` | `dagster_pandas.data_frame.CONSTRAINT_METADATA_KEY` | ثابت |
| `داجستير_بانداس_كونسترينتس_كونسترينت_ميتاداتا_KEY` | `dagster_pandas.constraints.CONSTRAINT_METADATA_KEY` | ثابت |
