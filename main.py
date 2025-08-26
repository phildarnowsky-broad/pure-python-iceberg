import os
import glob
import shutil
import pyarrow.parquet as pq
import pyarrow as pa
import polars as pl  # type: ignore
from pyiceberg.catalog import load_catalog
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, LongType, StringType, FloatType, BooleanType, ListType, StructType, IntegerType
from pyiceberg.partitioning import PartitionSpec, PartitionField, INITIAL_PARTITION_SPEC_ID, PARTITION_FIELD_ID_START
from pyiceberg.transforms import IdentityTransform

POS_BUCKET_SIZE = 500000


class IcebergPipeline:
    def __init__(self, parquet_input="large_dataset.parquet",
                 output_dir="./output_partitioned_parquet",
                 catalog_config=None,
                 namespace="default", 
                 table_name="my_iceberg_table",
                 partition_field_name="group"
                ):
        self.parquet_input = parquet_input
        self.output_dir = output_dir
        self.namespace = namespace
        self.table_name = table_name
        self.partition_field_name = partition_field_name
        if catalog_config is None:
            self.catalog_config = {
                "catalog_type": "sqlite",
                "uri": "sqlite:///catalog.db",
                "warehouse": "iceberg_warehouse"
            }
        else:
            self.catalog_config = catalog_config

    def get_catalog(self):
        config = self.catalog_config.copy()
        catalog_type = config.pop("catalog_type", "sqlite")
        return load_catalog(catalog_type, **config)

#   def infer_field_type_from_type(self, field_type):
#       if pa.types.is_integer(field_type):
#           return LongType
#       elif pa.types.is_floating(field_type):
#           return FloatType
#       elif pa.types.is_string(field_type):
#           return StringType
#       elif pa.types.is_boolean(field_type):
#           return BooleanType
#       elif pa.types.is_list(field_type):
#           breakpoint()
#           return ListType(element_type=self.infer_field_type(field_type.value_type))
#       else:
#           print(f"uninferrable type: {field_type}")
#           return StringType

    def infer_field_type(self, field):
        if pa.types.is_integer(field.type):
            return LongType
        elif pa.types.is_floating(field.type):
            return FloatType
        elif pa.types.is_string(field.type):
            return StringType
        elif pa.types.is_boolean(field.type):
            return BooleanType
#       elif pa.types.is_list(field.type):
#           return ListType(element_type=self.infer_field_type(field.type.value_type))
        else:
            print(f"uninferrable field: {field}")
            return StringType

    def infer_schema(self):
        sample_files = glob.glob(os.path.join(self.output_dir, "**", "*.parquet"), recursive=True)
        if not sample_files:
            raise ValueError("No parquet files found.")
        sample_schema = pq.read_schema(sample_files[0])
        fields = []
        fid = 1
#       for field in sample_schema:
#           t = self.infer_field_type(field)
#           fields.append(NestedField(fid, field.name, t(), required=not field.nullable))
#           fid += 1
        fields = [
            NestedField(1, 'qual', FloatType()),
            NestedField(2, 'filters', ListType(element_id=18, element_type=StringType(), element_required=False)),
            NestedField(3, 'variant_id', StringType()),
            NestedField(4, 'reference_genome', StringType()),
            NestedField(5, 'chrom', StringType()),
            NestedField(6, 'pos', LongType()),
            NestedField(7, 'end', LongType()),
            NestedField(8, 'length', ListType(element_id=19, element_type=LongType(), element_required=False)),
            NestedField(9, 'type', ListType(element_id=20, element_type=StringType(), element_required=False)),
            NestedField(10, 'alts', ListType(element_id=21, element_type=StringType(), element_required=False)),
            NestedField(11, 'xpos', LongType()),
            NestedField(12, 'xend', LongType()),
            NestedField(13, 'consequences', ListType(element_id=23, element_type=StructType(
                NestedField(24, 'consequence', StringType()),
                NestedField(25, 'genes', ListType(48, StringType(), element_required=False),
            )), element_required=False)),
            NestedField(14, 'intergenic', BooleanType()),
            NestedField(15, 'major_consequence', StringType()),
            NestedField(16, 'genes', ListType(element_id=22, element_type=StringType(), element_required=False)),
            NestedField(17, 'freq', StructType(
                NestedField(26, 'all', StructType(
                    NestedField(28, 'an', LongType()),
                    NestedField(29, 'ac', LongType()),
                    NestedField(30, 'af', FloatType()),
                    NestedField(31, 'homozygote_ref_count', LongType()),
                    NestedField(32, 'homozygote_alt_count', LongType()),
                    NestedField(33, 'heterozygote_count', LongType()),
                    NestedField(34, 'homozygote_ref_freq', FloatType()),
                    NestedField(35, 'homozygote_alt_freq', FloatType()),
                    NestedField(36, 'heterozygote_freq', FloatType())
                )),
                NestedField(37, 'populations', ListType(
                    38, StructType(
                        NestedField(49, 'id', StringType()),
                        NestedField(39, 'an', LongType()),
                        NestedField(40, 'ac', LongType()),
                        NestedField(41, 'af', FloatType()),
                        NestedField(42, 'homozygote_ref_count', LongType()),
                        NestedField(43, 'homozygote_alt_count', LongType()),
                        NestedField(44, 'heterozygote_count', LongType()),
                        NestedField(45, 'homozygote_ref_freq', FloatType()),
                        NestedField(46, 'homozygote_alt_freq', FloatType()),
                        NestedField(47, 'heterozygote_freq', FloatType())
                    ), element_required=False
                )))),
            NestedField(50, "pos_bucket", LongType()),
        ]
        return Schema(*fields)
   
    def run_pipeline(self):
        # Clear the output directory to avoid duplicate processing
        if os.path.exists(self.output_dir):
            shutil.rmtree(self.output_dir)
        os.makedirs(self.output_dir, exist_ok=True)
        
        df = pl.read_parquet(self.parquet_input)
        df = df.with_columns(
            (pl.col("pos").floordiv(POS_BUCKET_SIZE)).alias("pos_bucket")
        )
        df.write_parquet(self.output_dir, partition_by=["chrom", "pos_bucket"])
        print(f"Partitioned Parquet files written to: {self.output_dir}")
        
        # Load or create the catalog.
        catalog = self.get_catalog()
        os.makedirs(self.catalog_config["warehouse"], exist_ok=True)
        schema = self.infer_schema()

        # Determine the field id for the partition field.
        pfid = None
        for field in schema.fields:
            if field.name == self.partition_field_name:
                pfid = field.field_id
                break
        if pfid is None:
            raise ValueError(f"Partition field '{self.partition_field_name}' not found in inferred schema.")
        
        partition_field = PartitionField(
            name=self.partition_field_name,
            source_id=pfid,
            field_id=PARTITION_FIELD_ID_START,
            transform=IdentityTransform()
        )
        spec = PartitionSpec(spec_id=INITIAL_PARTITION_SPEC_ID, fields=(partition_field,))
        
        # Create the namespace (if it doesn't exist already)
        try:
            catalog.create_namespace(self.namespace)
            print(f"Namespace '{self.namespace}' created.")
        except Exception as e:
            print(f"Namespace '{self.namespace}' may already exist: {e}")
        
        table_identifier = f"{self.namespace}.{self.table_name}"
        table = catalog.create_table(table_identifier, schema=schema, partition_spec=spec)
        print(f"Iceberg table {table_identifier} created with partition spec on '{self.partition_field_name}'.")
        
        parquet_files = glob.glob(os.path.join(self.output_dir, "**", "*.parquet"), recursive=True)
        print(f"Found {len(parquet_files)} Parquet files to register.")

        freq_fields = [
            pa.field("an",  pa.int64()),
            pa.field("ac",  pa.int64()),
            pa.field("af",  pa.float32()),
            pa.field("homozygote_ref_count",  pa.int64()),
            pa.field("homozygote_alt_count",  pa.int64()),
            pa.field("heterozygote_count",  pa.int64()),
            pa.field("homozygote_ref_freq",  pa.float32()),
            pa.field("homozygote_alt_freq",  pa.float32()),
            pa.field("heterozygote_freq",  pa.float32()),
        ]
        pop_freq_fields = freq_fields.copy()
        pop_freq_fields.append(pa.field("id", pa.string()))
        all_freq_schema = pa.struct(freq_fields)
        pop_freq_schema = pa.struct(pop_freq_fields)

        
        # Define the forced schema for reading files.
        read_schema = pa.schema([
            pa.field("qual",  pa.float32()),
            pa.field("filters",  pa.list_(pa.string())),
            pa.field("variant_id",  pa.string()),
            pa.field("reference_genome",  pa.string()),
            pa.field("chrom",  pa.string()),
            pa.field("pos",  pa.int64()),
            pa.field("end",  pa.int64()),
            pa.field("length", pa.list_(pa.int64())),
            pa.field("type",  pa.list_(pa.string())),
            pa.field("alts",  pa.list_(pa.string())),
            pa.field("xpos",  pa.int64()),
            pa.field("xend",  pa.int64()),
            pa.field("consequences",  pa.list_(pa.struct([("consequence", pa.string()), ("genes", pa.list_(pa.string()))]))),
            pa.field("intergenic",  pa.bool_()),
            pa.field("major_consequence",  pa.string()),
            pa.field("genes",  pa.list_(pa.string())),
            pa.field(
                "freq",
                pa.struct([
                    ("all", all_freq_schema),
                    ("populations", pa.list_(pop_freq_schema))
                ]),
            ),
            pa.field("pos_bucket", pa.int64()),
        ])
        
        for file_path in parquet_files:
            try:
                pf = pq.ParquetFile(file_path)
                arrow_table = pf.read()
                gf = arrow_table.schema.field(self.partition_field_name)
                if pa.types.is_dictionary(gf.type):
                    idx = arrow_table.schema.get_field_index(self.partition_field_name)
                    arrow_table = arrow_table.set_column(
                        idx, 
                        self.partition_field_name,
                        arrow_table[self.partition_field_name].dictionary_decode()
                    )
                arrow_table = arrow_table.cast(read_schema)
            except Exception as e:
                print(f"Error reading or casting file {file_path}: {e}")
                continue
            table.append(arrow_table)
            print(f"Appended data from file: {file_path} (rows: {arrow_table.num_rows}, size: {os.path.getsize(file_path)} bytes)")
        
#       print("\n--- Iceberg Table Metadata ---")
#       print("Schema:")
#       print(table.schema())
        self.table = table
        self.catalog = catalog

    def print_snapshot_history(self):
        if not hasattr(self, "table"):
            print("Table not loaded. Run run_pipeline() first.")
            return
        print("\nSnapshot History:")
        for snap in self.table.history():
            print(snap)

if __name__ == "__main__":
    pipeline = IcebergPipeline(
        "gs://gnomad-browser-data-pipeline/phil-scratch/output/gnomad_v4_lr/lr_unflat/*.parquet",
        partition_field_name='chrom',
        table_name="long_reads"
    )
    pipeline.run_pipeline()
    pipeline.print_snapshot_history()
