"""مولّد تلقائياً — مكتبة dagster_pandas لـ APL.

مكتبة dagster_pandas للغة APL.

كل الأسماء وُلّدت آلياً من معرّفات الحزمة الحقيقية dagster_pandas، وتُرجم كل اسم إلى مسار
Python كامل. كل عنصر يشير إلى كائن Python حقيقي في الحزمة.
"""

import re

DAGSTER_PANDAS_FUNCS = {
    "داجستير_بانداس_بيانات_فرام_إنشاء_تابل_ستشيما_ميتاداتا_فروم_داتافرام": "dagster_pandas.data_frame.create_table_schema_metadata_from_dataframe",
    "داجستير_بانداس_بيانات_فرام_إنشاء_داجستير_بانداس_داتافرام_ديسكريبتيون": "dagster_pandas.data_frame.create_dagster_pandas_dataframe_description",
    "داجستير_بانداس_بيانات_فرام_إنشاء_داجستير_بانداس_داتافرام_نوع": "dagster_pandas.data_frame.create_dagster_pandas_dataframe_type",
    "داجستير_بانداس_بيانات_فرام_إنشاء_ستروكتوريد_داتافرام_نوع": "dagster_pandas.data_frame.create_structured_dataframe_type",
    "داجستير_بانداس_بيانات_فرام_دف_نوع_تشيك": "dagster_pandas.data_frame.df_type_check",
    "داجستير_بانداس_فاليداتيون_بانداس_كولومن": "dagster_pandas.validation.PandasColumn",
    "داجستير_بانداس_فاليداتيون_بانداس_كولومن_بولين_كولومن": "dagster_pandas.validation.PandasColumn.boolean_column",
    "داجستير_بانداس_فاليداتيون_بانداس_كولومن_تاريخ_ووقت_كولومن": "dagster_pandas.validation.PandasColumn.datetime_column",
    "داجستير_بانداس_فاليداتيون_بانداس_كولومن_عشري_كولومن": "dagster_pandas.validation.PandasColumn.float_column",
    "داجستير_بانداس_فاليداتيون_بانداس_كولومن_فاليدات": "dagster_pandas.validation.PandasColumn.validate",
    "داجستير_بانداس_فاليداتيون_بانداس_كولومن_كاتيجوريكال_كولومن": "dagster_pandas.validation.PandasColumn.categorical_column",
    "داجستير_بانداس_فاليداتيون_بانداس_كولومن_نص_كولومن": "dagster_pandas.validation.PandasColumn.string_column",
    "داجستير_بانداس_فاليداتيون_بانداس_كولومن_نوميريك_كولومن": "dagster_pandas.validation.PandasColumn.numeric_column",
    "داجستير_بانداس_فاليداتيون_بانداس_كولومن_يكسيستس": "dagster_pandas.validation.PandasColumn.exists",
    "داجستير_بانداس_فاليداتيون_بانداس_كولومن_ينتيجير_كولومن": "dagster_pandas.validation.PandasColumn.integer_column",
    "داجستير_بانداس_فاليداتيون_فاليدات_كونسترينتس": "dagster_pandas.validation.validate_constraints",
    "داجستير_بانداس_كونسترينتس_أدنى_قيمة_كولومن_كونسترينت": "dagster_pandas.constraints.MinValueColumnConstraint",
    "داجستير_بانداس_كونسترينتس_أدنى_قيمة_كولومن_كونسترينت_فاليدات": "dagster_pandas.constraints.MinValueColumnConstraint.validate",
    "داجستير_بانداس_كونسترينتس_أقصى_قيمة_كولومن_كونسترينت": "dagster_pandas.constraints.MaxValueColumnConstraint",
    "داجستير_بانداس_كونسترينتس_أقصى_قيمة_كولومن_كونسترينت_فاليدات": "dagster_pandas.constraints.MaxValueColumnConstraint.validate",
    "داجستير_بانداس_كونسترينتس_ابلي_يجنور_ميسينج_بيانات_إلى_ماسك": "dagster_pandas.constraints.apply_ignore_missing_data_to_mask",
    "داجستير_بانداس_كونسترينتس_بيانات_فرام_كونسترينت": "dagster_pandas.constraints.DataFrameConstraint",
    "داجستير_بانداس_كونسترينتس_بيانات_فرام_كونسترينت_فاليدات": "dagster_pandas.constraints.DataFrameConstraint.validate",
    "داجستير_بانداس_كونسترينتس_بيانات_فرام_كونسترينت_فيولاتيون_استثناء": "dagster_pandas.constraints.DataFrameConstraintViolationException",
    "داجستير_بانداس_كونسترينتس_بيانات_فرام_ويث_ميتاداتا_استثناء": "dagster_pandas.constraints.DataFrameWithMetadataException",
    "داجستير_بانداس_كونسترينتس_دتيب_ين_ضبط_فاليداتيون_فاكتوري": "dagster_pandas.constraints.dtype_in_set_validation_factory",
    "داجستير_بانداس_كونسترينتس_رو_عدد_كونسترينت": "dagster_pandas.constraints.RowCountConstraint",
    "داجستير_بانداس_كونسترينتس_رو_عدد_كونسترينت_فاليدات": "dagster_pandas.constraints.RowCountConstraint.validate",
    "داجستير_بانداس_كونسترينتس_صارم_كولومنس_كونسترينت": "dagster_pandas.constraints.StrictColumnsConstraint",
    "داجستير_بانداس_كونسترينتس_صارم_كولومنس_كونسترينت_فاليدات": "dagster_pandas.constraints.StrictColumnsConstraint.validate",
    "داجستير_بانداس_كونسترينتس_صارم_كولومنس_ويث_ميتاداتا": "dagster_pandas.constraints.StrictColumnsWithMetadata",
    "داجستير_بانداس_كونسترينتس_فريد_كولومن_كونسترينت": "dagster_pandas.constraints.UniqueColumnConstraint",
    "داجستير_بانداس_كونسترينتس_فريد_كولومن_كونسترينت_فاليدات": "dagster_pandas.constraints.UniqueColumnConstraint.validate",
    "داجستير_بانداس_كونسترينتس_كاتيجوريكال_كولومن_فاليداتور_فاكتوري": "dagster_pandas.constraints.categorical_column_validator_factory",
    "داجستير_بانداس_كونسترينتس_كاتيجوريكال_كولومن_كونسترينت": "dagster_pandas.constraints.CategoricalColumnConstraint",
    "داجستير_بانداس_كونسترينتس_كاتيجوريكال_كولومن_كونسترينت_فاليدات": "dagster_pandas.constraints.CategoricalColumnConstraint.validate",
    "داجستير_بانداس_كونسترينتس_كل_فريد_فاليداتور": "dagster_pandas.constraints.all_unique_validator",
    "داجستير_بانداس_كونسترينتس_كولومن_D_نوع_فن_كونسترينت": "dagster_pandas.constraints.ColumnDTypeFnConstraint",
    "داجستير_بانداس_كونسترينتس_كولومن_D_نوع_فن_كونسترينت_فاليدات": "dagster_pandas.constraints.ColumnDTypeFnConstraint.validate",
    "داجستير_بانداس_كونسترينتس_كولومن_D_نوع_ين_ضبط_كونسترينت": "dagster_pandas.constraints.ColumnDTypeInSetConstraint",
    "داجستير_بانداس_كونسترينتس_كولومن_D_نوع_ين_ضبط_كونسترينت_فاليدات": "dagster_pandas.constraints.ColumnDTypeInSetConstraint.validate",
    "داجستير_بانداس_كونسترينتس_كولومن_اجريجات_كونسترينت_ويث_ميتاداتا": "dagster_pandas.constraints.ColumnAggregateConstraintWithMetadata",
    "داجستير_بانداس_كونسترينتس_كولومن_اجريجات_كونسترينت_ويث_ميتاداتا_فاليدات": "dagster_pandas.constraints.ColumnAggregateConstraintWithMetadata.validate",
    "داجستير_بانداس_كونسترينتس_كولومن_كونسترينت": "dagster_pandas.constraints.ColumnConstraint",
    "داجستير_بانداس_كونسترينتس_كولومن_كونسترينت_جلب_وفيندينج_رو_أزواج": "dagster_pandas.constraints.ColumnConstraint.get_offending_row_pairs",
    "داجستير_بانداس_كونسترينتس_كولومن_كونسترينت_فاليدات": "dagster_pandas.constraints.ColumnConstraint.validate",
    "داجستير_بانداس_كونسترينتس_كولومن_كونسترينت_فيولاتيون_استثناء": "dagster_pandas.constraints.ColumnConstraintViolationException",
    "داجستير_بانداس_كونسترينتس_كولومن_كونسترينت_فيولاتيون_استثناء_كونستروكت_ميساج": "dagster_pandas.constraints.ColumnConstraintViolationException.construct_message",
    "داجستير_بانداس_كونسترينتس_كولومن_كونسترينت_ويث_ميتاداتا": "dagster_pandas.constraints.ColumnConstraintWithMetadata",
    "داجستير_بانداس_كونسترينتس_كولومن_كونسترينت_ويث_ميتاداتا_فاليدات": "dagster_pandas.constraints.ColumnConstraintWithMetadata.validate",
    "داجستير_بانداس_كونسترينتس_كولومن_مدى_فاليداتيون_فاكتوري": "dagster_pandas.constraints.column_range_validation_factory",
    "داجستير_بانداس_كونسترينتس_كولومن_مدى_كونسترينت_ويث_ميتاداتا": "dagster_pandas.constraints.ColumnRangeConstraintWithMetadata",
    "داجستير_بانداس_كونسترينتس_كولومن_مدى_كونسترينت_ويث_ميتاداتا_فاليدات": "dagster_pandas.constraints.ColumnRangeConstraintWithMetadata.validate",
    "داجستير_بانداس_كونسترينتس_كولومن_ويث_ميتاداتا_استثناء": "dagster_pandas.constraints.ColumnWithMetadataException",
    "داجستير_بانداس_كونسترينتس_كونسترينت": "dagster_pandas.constraints.Constraint",
    "داجستير_بانداس_كونسترينتس_كونسترينت_فيولاتيون_استثناء": "dagster_pandas.constraints.ConstraintViolationException",
    "داجستير_بانداس_كونسترينتس_كونسترينت_ويث_ميتاداتا": "dagster_pandas.constraints.ConstraintWithMetadata",
    "داجستير_بانداس_كونسترينتس_كونسترينت_ويث_ميتاداتا_اس_داجستير_نوع": "dagster_pandas.constraints.ConstraintWithMetadata.as_dagster_type",
    "داجستير_بانداس_كونسترينتس_كونسترينت_ويث_ميتاداتا_استثناء": "dagster_pandas.constraints.ConstraintWithMetadataException",
    "داجستير_بانداس_كونسترينتس_كونسترينت_ويث_ميتاداتا_استثناء_ريتورن_اس_تيبيتشيك": "dagster_pandas.constraints.ConstraintWithMetadataException.return_as_typecheck",
    "داجستير_بانداس_كونسترينتس_كونسترينت_ويث_ميتاداتا_استثناء_كونفيرت_إلى_ميتاداتا": "dagster_pandas.constraints.ConstraintWithMetadataException.convert_to_metadata",
    "داجستير_بانداس_كونسترينتس_كونسترينت_ويث_ميتاداتا_استثناء_نورماليز_ميتاداتا_جسون_قيمة": "dagster_pandas.constraints.ConstraintWithMetadataException.normalize_metadata_json_value",
    "داجستير_بانداس_كونسترينتس_كونسترينت_ويث_ميتاداتا_فاليدات": "dagster_pandas.constraints.ConstraintWithMetadata.validate",
    "داجستير_بانداس_كونسترينتس_مولتي_اجريجات_كونسترينت_ويث_ميتاداتا": "dagster_pandas.constraints.MultiAggregateConstraintWithMetadata",
    "داجستير_بانداس_كونسترينتس_مولتي_كولومن_كونسترينت_ويث_ميتاداتا": "dagster_pandas.constraints.MultiColumnConstraintWithMetadata",
    "داجستير_بانداس_كونسترينتس_مولتي_كولومن_كونسترينت_ويث_ميتاداتا_فاليدات": "dagster_pandas.constraints.MultiColumnConstraintWithMetadata.validate",
    "داجستير_بانداس_كونسترينتس_مولتي_كونسترينت_ويث_ميتاداتا": "dagster_pandas.constraints.MultiConstraintWithMetadata",
    "داجستير_بانداس_كونسترينتس_نون_نول_فاليداتيون": "dagster_pandas.constraints.non_null_validation",
    "داجستير_بانداس_كونسترينتس_نون_نولابل_كولومن_كونسترينت": "dagster_pandas.constraints.NonNullableColumnConstraint",
    "داجستير_بانداس_كونسترينتس_نون_نولابل_كولومن_كونسترينت_فاليدات": "dagster_pandas.constraints.NonNullableColumnConstraint.validate",
    "داجستير_بانداس_كونسترينتس_نونول": "dagster_pandas.constraints.nonnull",
    "داجستير_بانداس_كونسترينتس_ين_مدى_كولومن_كونسترينت": "dagster_pandas.constraints.InRangeColumnConstraint",
    "داجستير_بانداس_كونسترينتس_ين_مدى_كولومن_كونسترينت_فاليدات": "dagster_pandas.constraints.InRangeColumnConstraint.validate",
}

DAGSTER_PANDAS_CONSTS = {
    "داجستير_بانداس_بيانات_فرام_كونسترينت_ميتاداتا_KEY": "dagster_pandas.data_frame.CONSTRAINT_METADATA_KEY",
    "داجستير_بانداس_كونسترينتس_كونسترينت_ميتاداتا_KEY": "dagster_pandas.constraints.CONSTRAINT_METADATA_KEY",
}

IMPORT_MODULES = ['dagster_pandas', 'dagster_pandas.constraints', 'dagster_pandas.data_frame', 'dagster_pandas.validation']
IMPORT_CHECK = r"(?<![\w.])(?:dagster_pandas)\."
IMPORT_STATEMENT = "import " + ", ".join(IMPORT_MODULES)

DAGSTER_PANDAS_HELP = [
    "# dagster_pandas - مكتبة dagster_pandas للغة APL",
]

_DAGSTER_PANDAS_TOKEN = re.compile(
    r"(?P<dot>\.)?"
    r"(?P<word>(?!\d)[\w\u064B-\u065F\u0670]+)"
    r"(?P<open>\s*\()?"
)

USER_NAMES = set()


def _dagster_pandas_replace(match):
    dot = match.group("dot")
    word = match.group("word")
    open_paren = match.group("open")
    if word in USER_NAMES:
        return match.group(0)
    if dot:
        return match.group(0)
    if word in DAGSTER_PANDAS_CONSTS:
        return DAGSTER_PANDAS_CONSTS[word]
    if word in DAGSTER_PANDAS_FUNCS:
        return DAGSTER_PANDAS_FUNCS[word] + (open_paren or "")
    return match.group(0)


def DAGSTER_PANDAS_SUBSTITUTE(text):
    """يترجم كلمات المكتبة في نص واحد ويُرجع المترجم."""
    if not text:
        return text
    return _DAGSTER_PANDAS_TOKEN.sub(_dagster_pandas_replace, text)
