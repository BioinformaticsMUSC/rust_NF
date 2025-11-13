# NF with RUST

## Getting Started

### Prerequisites
- Access to a compute node
- Singularity installed

### Building the Container
```bash
singularity build rust_NF.sif singularity_build_v2.def
```

### Setting Environment Variables
```bash
BAMFILE=/project/stefanoberto/musc/greige/run/25AGSVCC0103/outs/possorted_genome_bam.bam
PARQUETFILE=/scratch/bryangranger/rust_bam/rust_NF/out2.parquet
CSVFILE=/scratch/bryangranger/rust_bam/test_csv.csv
```

### Running the Application
```bash
singularity run rust_NF.sif $BAMFILE $PARQUETFILE $CSVFILE
```