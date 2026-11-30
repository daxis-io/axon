use arrow_array::{Array, Float64Array, Int64Array};
use arrow_schema::{DataType, Field, Schema};
use axon_scan_reducer::finalize_aggregates;
use axon_scan_task::{AggFuncV1, AggSpecV1, AggStateV1, GroupStateV1, PartialAggSpecV1, ScalarV1};
use std::sync::Arc;

#[test]
fn finalizes_counts_average_and_input_typed_min() {
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, true)]));
    let spec = PartialAggSpecV1 {
        group_by: vec![],
        aggs: vec![
            AggSpecV1 {
                func: AggFuncV1::CountStar,
                column: None,
                alias: "n".into(),
            },
            AggSpecV1 {
                func: AggFuncV1::Avg,
                column: Some("x".into()),
                alias: "mean".into(),
            },
            AggSpecV1 {
                func: AggFuncV1::Min,
                column: Some("x".into()),
                alias: "min".into(),
            },
        ],
    };
    let states = vec![
        AggStateV1::Count(2),
        AggStateV1::Avg {
            sum: Some(ScalarV1::Int64(3)),
            count: 2,
        },
        AggStateV1::Min(Some(ScalarV1::Int64(1))),
    ];
    let batch = finalize_aggregates(
        schema,
        &spec,
        vec![GroupStateV1 {
            keys: vec![],
            states,
        }],
    )
    .unwrap();
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        2
    );
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .value(0),
        1.5
    );
    assert_eq!(batch.column(2).data_type(), &DataType::Int32);
}
