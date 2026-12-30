use avro_core::avro::binary::AvroWrite;
use avro_core::avro::codec::Codec;
use avro_core::avro::container::{ContainerWriter, FileInfo, generate_sync};

const CODECS: [Codec; 7] = [
    Codec::Null,
    Codec::Deflate,
    Codec::Snappy,
    Codec::Lzma,
    Codec::Zstandard,
    Codec::Bzip2,
    Codec::Xz,
];

const SCHEMA: &str = r#"{"type":"record","name":"row","namespace":"test","fields":[{"name":"id","type":{"type":"long"},"field-id":1},{"name":"name","type":["null",{"type":"string"}]}]}"#;

fn encoded_rows(start: i64, count: i64) -> Vec<u8> {
    let mut out = Vec::new();
    for id in start..start + count {
        out.write_long(id);
        out.write_long(1);
        out.write_bytes(format!("row number {id}").as_bytes());
    }
    out
}

#[test]
fn written_files_parse_back_for_every_codec() {
    let metadata = vec![
        ("iceberg.schema".to_owned(), "{}".to_owned()),
        ("format-version".to_owned(), "2".to_owned()),
    ];
    let blocks: Vec<(u64, Vec<u8>)> = vec![
        (1, encoded_rows(0, 1)),
        (1000, encoded_rows(1, 1000)),
        (50_000, encoded_rows(1001, 50_000)),
    ];
    for codec in CODECS {
        let sync = generate_sync();
        let mut writer = ContainerWriter::new(codec, sync);
        let mut file = Vec::new();
        writer.write_header(&mut file, SCHEMA, &metadata);
        let header_len = file.len();

        for (count, data) in &blocks {
            writer.write_block(&mut file, *count, data).unwrap();
        }

        let info = FileInfo::parse(&file).unwrap();
        assert_eq!(info.codec, codec);
        assert_eq!(info.sync, sync);
        assert_eq!(info.schema.to_json(), SCHEMA);
        let mut expected_metadata = vec![
            ("avro.codec".to_owned(), codec.name().as_bytes().to_vec()),
            ("avro.schema".to_owned(), SCHEMA.as_bytes().to_vec()),
        ];
        expected_metadata.extend(
            metadata
                .iter()
                .map(|(k, v)| (k.clone(), v.as_bytes().to_vec())),
        );
        assert_eq!(info.metadata, expected_metadata);
        assert_eq!(info.blocks.len(), blocks.len());
        assert!(info.blocks[0].offset > header_len);
        let mut scratch = Vec::new();
        for (block, (count, data)) in info.blocks.iter().zip(&blocks) {
            assert_eq!(block.object_count, *count);
            let decoded = info.decode_block(&file, block, &mut scratch).unwrap();
            assert!(decoded == data.as_slice(), "{codec:?}");
        }
    }
}

#[test]
fn header_only_file_has_no_blocks() {
    let mut file = Vec::new();
    ContainerWriter::new(Codec::Null, generate_sync()).write_header(&mut file, "\"int\"", &[]);
    let info = FileInfo::parse(&file).unwrap();
    assert!(info.blocks.is_empty());
    assert_eq!(info.schema.to_json(), r#"{"type":"int"}"#);
}
