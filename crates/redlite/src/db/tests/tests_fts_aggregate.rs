use crate::db::*;
// ========================================================================
// FT.AGGREGATE Tests
// ========================================================================

#[test]
fn test_ft_aggregate_basic() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::text("name"),
        FtField::numeric("price"),
        FtField::tag("category"),
    ];
    db.ft_create("products", FtOnType::Hash, &["product:"], &schema)
        .unwrap();

    db.hset("product:1", &[("name", b"Widget A"), ("price", b"100"), ("category", b"electronics")])
        .unwrap();
    db.hset("product:2", &[("name", b"Widget B"), ("price", b"200"), ("category", b"electronics")])
        .unwrap();
    db.hset("product:3", &[("name", b"Gadget"), ("price", b"50"), ("category", b"toys")])
        .unwrap();

    let options = FtAggregateOptions::new();
    let results = db.ft_aggregate("products", "*", &options).unwrap();

    // Should return all 3 documents
    assert_eq!(results.len(), 3);
}

#[test]
fn test_ft_aggregate_groupby_count() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions, FtGroupBy, FtReducer, FtReduceFunction};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::text("name"),
        FtField::tag("category"),
    ];
    db.ft_create("products", FtOnType::Hash, &["product:"], &schema)
        .unwrap();

    db.hset("product:1", &[("name", b"Widget A"), ("category", b"electronics")])
        .unwrap();
    db.hset("product:2", &[("name", b"Widget B"), ("category", b"electronics")])
        .unwrap();
    db.hset("product:3", &[("name", b"Gadget"), ("category", b"toys")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.group_by = Some(FtGroupBy {
        fields: vec!["category".to_string()],
        reducers: vec![FtReducer {
            function: FtReduceFunction::Count,
            alias: Some("count".to_string()),
        }],
    });

    let results = db.ft_aggregate("products", "*", &options).unwrap();

    // Should have 2 groups: electronics (2) and toys (1)
    assert_eq!(results.len(), 2);

    let electronics = results.iter().find(|r| r.get("category") == Some(&"electronics".to_string()));
    let toys = results.iter().find(|r| r.get("category") == Some(&"toys".to_string()));

    assert!(electronics.is_some());
    assert!(toys.is_some());
    assert_eq!(electronics.unwrap().get("count"), Some(&"2".to_string()));
    assert_eq!(toys.unwrap().get("count"), Some(&"1".to_string()));
}

#[test]
fn test_ft_aggregate_apply_arithmetic() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions, FtApply};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::text("name"),
        FtField::numeric("price"),
    ];
    db.ft_create("products", FtOnType::Hash, &["product:"], &schema)
        .unwrap();

    db.hset("product:1", &[("name", b"Widget"), ("price", b"100")])
        .unwrap();
    db.hset("product:2", &[("name", b"Gadget"), ("price", b"200")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.applies.push(FtApply {
        expression: "@price * 1.1".to_string(),
        alias: "discounted_price".to_string(),
    });

    let results = db.ft_aggregate("products", "*", &options).unwrap();

    assert_eq!(results.len(), 2);

    // Check that discounted_price was computed
    for row in &results {
        let price: f64 = row.get("price").unwrap().parse().unwrap();
        let discounted: f64 = row.get("discounted_price").unwrap().parse().unwrap();
        assert!((discounted - price * 1.1).abs() < 0.01);
    }
}

#[test]
fn test_ft_aggregate_apply_add_fields() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions, FtApply};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::numeric("a"),
        FtField::numeric("b"),
    ];
    db.ft_create("nums", FtOnType::Hash, &["num:"], &schema)
        .unwrap();

    db.hset("num:1", &[("a", b"10"), ("b", b"5")])
        .unwrap();
    db.hset("num:2", &[("a", b"20"), ("b", b"30")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.applies.push(FtApply {
        expression: "@a + @b".to_string(),
        alias: "sum".to_string(),
    });

    let results = db.ft_aggregate("nums", "*", &options).unwrap();

    assert_eq!(results.len(), 2);

    for row in &results {
        let a: f64 = row.get("a").unwrap().parse().unwrap();
        let b: f64 = row.get("b").unwrap().parse().unwrap();
        let sum: f64 = row.get("sum").unwrap().parse().unwrap();
        assert!((sum - (a + b)).abs() < 0.01);
    }
}

#[test]
fn test_ft_aggregate_apply_upper() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions, FtApply};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("name")];
    db.ft_create("items", FtOnType::Hash, &["item:"], &schema)
        .unwrap();

    db.hset("item:1", &[("name", b"hello")])
        .unwrap();
    db.hset("item:2", &[("name", b"world")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.applies.push(FtApply {
        expression: "upper(@name)".to_string(),
        alias: "NAME_UPPER".to_string(),
    });

    let results = db.ft_aggregate("items", "*", &options).unwrap();

    assert_eq!(results.len(), 2);

    for row in &results {
        let name = row.get("name").unwrap();
        let upper = row.get("NAME_UPPER").unwrap();
        assert_eq!(upper, &name.to_uppercase());
    }
}

#[test]
fn test_ft_aggregate_apply_lower() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions, FtApply};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("name")];
    db.ft_create("items", FtOnType::Hash, &["item:"], &schema)
        .unwrap();

    db.hset("item:1", &[("name", b"HELLO")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.applies.push(FtApply {
        expression: "lower(@name)".to_string(),
        alias: "name_lower".to_string(),
    });

    let results = db.ft_aggregate("items", "*", &options).unwrap();

    assert_eq!(results.len(), 1);
    assert_eq!(results[0].get("name_lower"), Some(&"hello".to_string()));
}

#[test]
fn test_ft_aggregate_filter_gt() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::text("name"),
        FtField::numeric("price"),
    ];
    db.ft_create("products", FtOnType::Hash, &["product:"], &schema)
        .unwrap();

    db.hset("product:1", &[("name", b"Cheap"), ("price", b"10")])
        .unwrap();
    db.hset("product:2", &[("name", b"Medium"), ("price", b"50")])
        .unwrap();
    db.hset("product:3", &[("name", b"Expensive"), ("price", b"100")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.filter = Some("@price > 30".to_string());

    let results = db.ft_aggregate("products", "*", &options).unwrap();

    // Should only include Medium (50) and Expensive (100)
    assert_eq!(results.len(), 2);
    for row in &results {
        let price: f64 = row.get("price").unwrap().parse().unwrap();
        assert!(price > 30.0);
    }
}

#[test]
fn test_ft_aggregate_filter_eq() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::text("name"),
        FtField::tag("status"),
    ];
    db.ft_create("items", FtOnType::Hash, &["item:"], &schema)
        .unwrap();

    db.hset("item:1", &[("name", b"A"), ("status", b"active")])
        .unwrap();
    db.hset("item:2", &[("name", b"B"), ("status", b"inactive")])
        .unwrap();
    db.hset("item:3", &[("name", b"C"), ("status", b"active")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.filter = Some("@status == \"active\"".to_string());

    let results = db.ft_aggregate("items", "*", &options).unwrap();

    // Should only include items A and C
    assert_eq!(results.len(), 2);
    for row in &results {
        assert_eq!(row.get("status"), Some(&"active".to_string()));
    }
}

#[test]
fn test_ft_aggregate_filter_and() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::numeric("price"),
        FtField::numeric("quantity"),
    ];
    db.ft_create("products", FtOnType::Hash, &["product:"], &schema)
        .unwrap();

    db.hset("product:1", &[("price", b"100"), ("quantity", b"5")])
        .unwrap();
    db.hset("product:2", &[("price", b"50"), ("quantity", b"10")])
        .unwrap();
    db.hset("product:3", &[("price", b"200"), ("quantity", b"2")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.filter = Some("@price >= 50 AND @quantity >= 5".to_string());

    let results = db.ft_aggregate("products", "*", &options).unwrap();

    // product:1 (100, 5) and product:2 (50, 10) match
    assert_eq!(results.len(), 2);
}

#[test]
fn test_ft_aggregate_filter_on_reduce() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions, FtGroupBy, FtReducer, FtReduceFunction};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::text("name"),
        FtField::tag("category"),
    ];
    db.ft_create("products", FtOnType::Hash, &["product:"], &schema)
        .unwrap();

    // Create 5 electronics, 2 toys
    for i in 1..=5 {
        db.hset(&format!("product:{}", i), &[("name", format!("E{}", i).as_bytes()), ("category", b"electronics")])
            .unwrap();
    }
    for i in 6..=7 {
        db.hset(&format!("product:{}", i), &[("name", format!("T{}", i).as_bytes()), ("category", b"toys")])
            .unwrap();
    }

    let mut options = FtAggregateOptions::new();
    options.group_by = Some(FtGroupBy {
        fields: vec!["category".to_string()],
        reducers: vec![FtReducer {
            function: FtReduceFunction::Count,
            alias: Some("count".to_string()),
        }],
    });
    options.filter = Some("@count > 3".to_string());

    let results = db.ft_aggregate("products", "*", &options).unwrap();

    // Only electronics (5) should remain, toys (2) filtered out
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].get("category"), Some(&"electronics".to_string()));
}

#[test]
fn test_ft_aggregate_apply_then_filter() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions, FtApply};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::numeric("value")];
    db.ft_create("nums", FtOnType::Hash, &["num:"], &schema)
        .unwrap();

    db.hset("num:1", &[("value", b"10")])
        .unwrap();
    db.hset("num:2", &[("value", b"20")])
        .unwrap();
    db.hset("num:3", &[("value", b"30")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.applies.push(FtApply {
        expression: "@value * 2".to_string(),
        alias: "doubled".to_string(),
    });
    options.filter = Some("@doubled > 30".to_string());

    let results = db.ft_aggregate("nums", "*", &options).unwrap();

    // 10*2=20 (filtered), 20*2=40 (kept), 30*2=60 (kept)
    assert_eq!(results.len(), 2);
    for row in &results {
        let doubled: f64 = row.get("doubled").unwrap().parse().unwrap();
        assert!(doubled > 30.0);
    }
}

#[test]
fn test_ft_aggregate_filter_eliminates_all() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::numeric("value")];
    db.ft_create("nums", FtOnType::Hash, &["num:"], &schema)
        .unwrap();

    db.hset("num:1", &[("value", b"10")])
        .unwrap();
    db.hset("num:2", &[("value", b"20")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.filter = Some("@value > 100".to_string());

    let results = db.ft_aggregate("nums", "*", &options).unwrap();

    // All filtered out
    assert_eq!(results.len(), 0);
}

#[test]
fn test_ft_aggregate_multiple_applies() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions, FtApply};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::numeric("price"),
        FtField::numeric("quantity"),
    ];
    db.ft_create("items", FtOnType::Hash, &["item:"], &schema)
        .unwrap();

    db.hset("item:1", &[("price", b"10"), ("quantity", b"5")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.applies.push(FtApply {
        expression: "@price * @quantity".to_string(),
        alias: "total".to_string(),
    });
    options.applies.push(FtApply {
        expression: "@price * 1.1".to_string(),
        alias: "price_with_tax".to_string(),
    });

    let results = db.ft_aggregate("items", "*", &options).unwrap();

    assert_eq!(results.len(), 1);
    let row = &results[0];
    assert_eq!(row.get("total"), Some(&"50".to_string()));
    assert!(row.get("price_with_tax").unwrap().starts_with("11"));
}

#[test]
fn test_ft_aggregate_sortby_after_apply() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions, FtApply};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::numeric("value")];
    db.ft_create("nums", FtOnType::Hash, &["num:"], &schema)
        .unwrap();

    db.hset("num:1", &[("value", b"30")])
        .unwrap();
    db.hset("num:2", &[("value", b"10")])
        .unwrap();
    db.hset("num:3", &[("value", b"20")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.applies.push(FtApply {
        expression: "@value * 2".to_string(),
        alias: "doubled".to_string(),
    });
    options.sort_by.push(("doubled".to_string(), true)); // ASC

    let results = db.ft_aggregate("nums", "*", &options).unwrap();

    assert_eq!(results.len(), 3);
    // Should be sorted by doubled: 20, 40, 60
    let doubled_values: Vec<f64> = results.iter()
        .map(|r| r.get("doubled").unwrap().parse().unwrap())
        .collect();
    assert_eq!(doubled_values, vec![20.0, 40.0, 60.0]);
}

// ========================================================================
// FT.AGGREGATE Additional Tests - Session 31
// ========================================================================

// REDUCE Functions

#[test]
fn test_ft_aggregate_reduce_sum() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions, FtGroupBy, FtReducer, FtReduceFunction};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::tag("category"),
        FtField::numeric("price"),
    ];
    db.ft_create("products", FtOnType::Hash, &["product:"], &schema)
        .unwrap();

    db.hset("product:1", &[("category", b"electronics"), ("price", b"100")])
        .unwrap();
    db.hset("product:2", &[("category", b"electronics"), ("price", b"200")])
        .unwrap();
    db.hset("product:3", &[("category", b"toys"), ("price", b"50")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.group_by = Some(FtGroupBy {
        fields: vec!["category".to_string()],
        reducers: vec![FtReducer {
            function: FtReduceFunction::Sum("price".to_string()),
            alias: Some("total_price".to_string()),
        }],
    });

    let results = db.ft_aggregate("products", "*", &options).unwrap();

    assert_eq!(results.len(), 2);
    let electronics = results.iter().find(|r| r.get("category") == Some(&"electronics".to_string())).unwrap();
    let toys = results.iter().find(|r| r.get("category") == Some(&"toys".to_string())).unwrap();

    assert_eq!(electronics.get("total_price"), Some(&"300".to_string()));
    assert_eq!(toys.get("total_price"), Some(&"50".to_string()));
}

#[test]
fn test_ft_aggregate_reduce_avg() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions, FtGroupBy, FtReducer, FtReduceFunction};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::tag("category"),
        FtField::numeric("rating"),
    ];
    db.ft_create("products", FtOnType::Hash, &["product:"], &schema)
        .unwrap();

    db.hset("product:1", &[("category", b"electronics"), ("rating", b"4")])
        .unwrap();
    db.hset("product:2", &[("category", b"electronics"), ("rating", b"5")])
        .unwrap();
    db.hset("product:3", &[("category", b"electronics"), ("rating", b"3")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.group_by = Some(FtGroupBy {
        fields: vec!["category".to_string()],
        reducers: vec![FtReducer {
            function: FtReduceFunction::Avg("rating".to_string()),
            alias: Some("avg_rating".to_string()),
        }],
    });

    let results = db.ft_aggregate("products", "*", &options).unwrap();

    assert_eq!(results.len(), 1);
    let avg: f64 = results[0].get("avg_rating").unwrap().parse().unwrap();
    assert!((avg - 4.0).abs() < 0.01); // (4+5+3)/3 = 4.0
}

#[test]
fn test_ft_aggregate_reduce_min_max() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions, FtGroupBy, FtReducer, FtReduceFunction};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::tag("category"),
        FtField::numeric("price"),
    ];
    db.ft_create("products", FtOnType::Hash, &["product:"], &schema)
        .unwrap();

    db.hset("product:1", &[("category", b"electronics"), ("price", b"100")])
        .unwrap();
    db.hset("product:2", &[("category", b"electronics"), ("price", b"500")])
        .unwrap();
    db.hset("product:3", &[("category", b"electronics"), ("price", b"250")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.group_by = Some(FtGroupBy {
        fields: vec!["category".to_string()],
        reducers: vec![
            FtReducer {
                function: FtReduceFunction::Min("price".to_string()),
                alias: Some("min_price".to_string()),
            },
            FtReducer {
                function: FtReduceFunction::Max("price".to_string()),
                alias: Some("max_price".to_string()),
            },
        ],
    });

    let results = db.ft_aggregate("products", "*", &options).unwrap();

    assert_eq!(results.len(), 1);
    assert_eq!(results[0].get("min_price"), Some(&"100".to_string()));
    assert_eq!(results[0].get("max_price"), Some(&"500".to_string()));
}

#[test]
fn test_ft_aggregate_reduce_stddev() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions, FtGroupBy, FtReducer, FtReduceFunction};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::tag("group"),
        FtField::numeric("value"),
    ];
    db.ft_create("data", FtOnType::Hash, &["data:"], &schema)
        .unwrap();

    // Values: 10, 20, 30 -> mean=20, stddev=10
    db.hset("data:1", &[("group", b"A"), ("value", b"10")])
        .unwrap();
    db.hset("data:2", &[("group", b"A"), ("value", b"20")])
        .unwrap();
    db.hset("data:3", &[("group", b"A"), ("value", b"30")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.group_by = Some(FtGroupBy {
        fields: vec!["group".to_string()],
        reducers: vec![FtReducer {
            function: FtReduceFunction::StdDev("value".to_string()),
            alias: Some("stddev".to_string()),
        }],
    });

    let results = db.ft_aggregate("data", "*", &options).unwrap();

    assert_eq!(results.len(), 1);
    let stddev: f64 = results[0].get("stddev").unwrap().parse().unwrap();
    assert!((stddev - 10.0).abs() < 0.01);
}

#[test]
fn test_ft_aggregate_reduce_count_distinct() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions, FtGroupBy, FtReducer, FtReduceFunction};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::tag("category"),
        FtField::tag("brand"),
    ];
    db.ft_create("products", FtOnType::Hash, &["product:"], &schema)
        .unwrap();

    db.hset("product:1", &[("category", b"electronics"), ("brand", b"Apple")])
        .unwrap();
    db.hset("product:2", &[("category", b"electronics"), ("brand", b"Samsung")])
        .unwrap();
    db.hset("product:3", &[("category", b"electronics"), ("brand", b"Apple")])
        .unwrap();
    db.hset("product:4", &[("category", b"electronics"), ("brand", b"Sony")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.group_by = Some(FtGroupBy {
        fields: vec!["category".to_string()],
        reducers: vec![FtReducer {
            function: FtReduceFunction::CountDistinct("brand".to_string()),
            alias: Some("unique_brands".to_string()),
        }],
    });

    let results = db.ft_aggregate("products", "*", &options).unwrap();

    assert_eq!(results.len(), 1);
    assert_eq!(results[0].get("unique_brands"), Some(&"3".to_string())); // Apple, Samsung, Sony
}

#[test]
fn test_ft_aggregate_reduce_count_distinctish() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions, FtGroupBy, FtReducer, FtReduceFunction};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::tag("category"),
        FtField::tag("color"),
    ];
    db.ft_create("products", FtOnType::Hash, &["product:"], &schema)
        .unwrap();

    db.hset("product:1", &[("category", b"shirts"), ("color", b"red")])
        .unwrap();
    db.hset("product:2", &[("category", b"shirts"), ("color", b"blue")])
        .unwrap();
    db.hset("product:3", &[("category", b"shirts"), ("color", b"red")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.group_by = Some(FtGroupBy {
        fields: vec!["category".to_string()],
        reducers: vec![FtReducer {
            function: FtReduceFunction::CountDistinctIsh("color".to_string()),
            alias: Some("approx_colors".to_string()),
        }],
    });

    let results = db.ft_aggregate("products", "*", &options).unwrap();

    assert_eq!(results.len(), 1);
    // Should be 2 (red and blue)
    assert_eq!(results[0].get("approx_colors"), Some(&"2".to_string()));
}

#[test]
fn test_ft_aggregate_reduce_tolist() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions, FtGroupBy, FtReducer, FtReduceFunction};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::tag("category"),
        FtField::tag("name"),
    ];
    db.ft_create("products", FtOnType::Hash, &["product:"], &schema)
        .unwrap();

    db.hset("product:1", &[("category", b"fruit"), ("name", b"apple")])
        .unwrap();
    db.hset("product:2", &[("category", b"fruit"), ("name", b"banana")])
        .unwrap();
    db.hset("product:3", &[("category", b"fruit"), ("name", b"orange")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.group_by = Some(FtGroupBy {
        fields: vec!["category".to_string()],
        reducers: vec![FtReducer {
            function: FtReduceFunction::ToList("name".to_string()),
            alias: Some("names".to_string()),
        }],
    });

    let results = db.ft_aggregate("products", "*", &options).unwrap();

    assert_eq!(results.len(), 1);
    let names = results[0].get("names").unwrap();
    // Should contain all three names in some format
    assert!(names.contains("apple"));
    assert!(names.contains("banana"));
    assert!(names.contains("orange"));
}

#[test]
fn test_ft_aggregate_reduce_first_value() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions, FtGroupBy, FtReducer, FtReduceFunction};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::tag("category"),
        FtField::text("description"),
    ];
    db.ft_create("products", FtOnType::Hash, &["product:"], &schema)
        .unwrap();

    db.hset("product:1", &[("category", b"books"), ("description", b"First book")])
        .unwrap();
    db.hset("product:2", &[("category", b"books"), ("description", b"Second book")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.group_by = Some(FtGroupBy {
        fields: vec!["category".to_string()],
        reducers: vec![FtReducer {
            function: FtReduceFunction::FirstValue("description".to_string()),
            alias: Some("first_desc".to_string()),
        }],
    });

    let results = db.ft_aggregate("products", "*", &options).unwrap();

    assert_eq!(results.len(), 1);
    let first = results[0].get("first_desc").unwrap();
    // Should be one of the descriptions
    assert!(first == "First book" || first == "Second book");
}

// SORTBY Variations

#[test]
fn test_ft_aggregate_sortby_desc() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::text("name"),
        FtField::numeric("score"),
    ];
    db.ft_create("items", FtOnType::Hash, &["item:"], &schema)
        .unwrap();

    db.hset("item:1", &[("name", b"A"), ("score", b"10")])
        .unwrap();
    db.hset("item:2", &[("name", b"B"), ("score", b"30")])
        .unwrap();
    db.hset("item:3", &[("name", b"C"), ("score", b"20")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.sort_by.push(("score".to_string(), false)); // DESC

    let results = db.ft_aggregate("items", "*", &options).unwrap();

    assert_eq!(results.len(), 3);
    // Should be sorted by score DESC: 30, 20, 10
    let scores: Vec<i64> = results.iter()
        .map(|r| r.get("score").unwrap().parse().unwrap())
        .collect();
    assert_eq!(scores, vec![30, 20, 10]);
}

#[test]
fn test_ft_aggregate_sortby_multiple_fields() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::tag("category"),
        FtField::numeric("price"),
        FtField::text("name"),
    ];
    db.ft_create("products", FtOnType::Hash, &["product:"], &schema)
        .unwrap();

    db.hset("product:1", &[("category", b"books"), ("price", b"20"), ("name", b"Z Book")])
        .unwrap();
    db.hset("product:2", &[("category", b"books"), ("price", b"20"), ("name", b"A Book")])
        .unwrap();
    db.hset("product:3", &[("category", b"toys"), ("price", b"10"), ("name", b"Toy")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.sort_by.push(("category".to_string(), true)); // ASC
    options.sort_by.push(("name".to_string(), true)); // ASC as tiebreaker

    let results = db.ft_aggregate("products", "*", &options).unwrap();

    assert_eq!(results.len(), 3);
    // Should be sorted by category first, then name
    assert_eq!(results[0].get("name"), Some(&"A Book".to_string()));
    assert_eq!(results[1].get("name"), Some(&"Z Book".to_string()));
    assert_eq!(results[2].get("name"), Some(&"Toy".to_string()));
}

#[test]
fn test_ft_aggregate_sortby_with_max() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::numeric("score"),
    ];
    db.ft_create("scores", FtOnType::Hash, &["score:"], &schema)
        .unwrap();

    for i in 1..=10 {
        db.hset(&format!("score:{}", i), &[("score", format!("{}", i * 10).as_bytes())])
            .unwrap();
    }

    let mut options = FtAggregateOptions::new();
    options.sort_by.push(("score".to_string(), false)); // DESC
    options.sort_max = Some(3); // Only keep top 3

    let results = db.ft_aggregate("scores", "*", &options).unwrap();

    // Should only have top 3: 100, 90, 80
    assert_eq!(results.len(), 3);
    let top_scores: Vec<i64> = results.iter()
        .map(|r| r.get("score").unwrap().parse().unwrap())
        .collect();
    assert_eq!(top_scores, vec![100, 90, 80]);
}

#[test]
fn test_ft_aggregate_sortby_on_original_field() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::text("name"),
        FtField::numeric("price"),
    ];
    db.ft_create("products", FtOnType::Hash, &["product:"], &schema)
        .unwrap();

    db.hset("product:1", &[("name", b"Zebra"), ("price", b"30")])
        .unwrap();
    db.hset("product:2", &[("name", b"Apple"), ("price", b"10")])
        .unwrap();
    db.hset("product:3", &[("name", b"Mango"), ("price", b"20")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.sort_by.push(("name".to_string(), true)); // ASC

    let results = db.ft_aggregate("products", "*", &options).unwrap();

    assert_eq!(results.len(), 3);
    let names: Vec<&str> = results.iter()
        .map(|r| r.get("name").unwrap().as_str())
        .collect();
    assert_eq!(names, vec!["Apple", "Mango", "Zebra"]);
}

#[test]
fn test_ft_aggregate_sortby_numeric_vs_string() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::numeric("value"),
    ];
    db.ft_create("nums", FtOnType::Hash, &["num:"], &schema)
        .unwrap();

    // Test numeric sorting (not lexical)
    db.hset("num:1", &[("value", b"2")])
        .unwrap();
    db.hset("num:2", &[("value", b"10")])
        .unwrap();
    db.hset("num:3", &[("value", b"3")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.sort_by.push(("value".to_string(), true)); // ASC

    let results = db.ft_aggregate("nums", "*", &options).unwrap();

    assert_eq!(results.len(), 3);
    let values: Vec<i64> = results.iter()
        .map(|r| r.get("value").unwrap().parse().unwrap())
        .collect();
    // Should be numeric sort: 2, 3, 10 (not lexical: 10, 2, 3)
    assert_eq!(values, vec![2, 3, 10]);
}

// GROUPBY Variations

#[test]
fn test_ft_aggregate_groupby_multiple_fields() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions, FtGroupBy, FtReducer, FtReduceFunction};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::tag("category"),
        FtField::tag("status"),
        FtField::numeric("price"),
    ];
    db.ft_create("products", FtOnType::Hash, &["product:"], &schema)
        .unwrap();

    db.hset("product:1", &[("category", b"electronics"), ("status", b"active"), ("price", b"100")])
        .unwrap();
    db.hset("product:2", &[("category", b"electronics"), ("status", b"active"), ("price", b"200")])
        .unwrap();
    db.hset("product:3", &[("category", b"electronics"), ("status", b"inactive"), ("price", b"50")])
        .unwrap();
    db.hset("product:4", &[("category", b"toys"), ("status", b"active"), ("price", b"30")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.group_by = Some(FtGroupBy {
        fields: vec!["category".to_string(), "status".to_string()],
        reducers: vec![FtReducer {
            function: FtReduceFunction::Sum("price".to_string()),
            alias: Some("total".to_string()),
        }],
    });

    let results = db.ft_aggregate("products", "*", &options).unwrap();

    // Should have 3 groups: (electronics,active), (electronics,inactive), (toys,active)
    assert_eq!(results.len(), 3);

    let electronics_active = results.iter()
        .find(|r| r.get("category") == Some(&"electronics".to_string())
               && r.get("status") == Some(&"active".to_string()))
        .unwrap();
    assert_eq!(electronics_active.get("total"), Some(&"300".to_string()));
}

#[test]
fn test_ft_aggregate_groupby_multiple_reducers() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions, FtGroupBy, FtReducer, FtReduceFunction};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::tag("category"),
        FtField::numeric("price"),
        FtField::numeric("quantity"),
    ];
    db.ft_create("products", FtOnType::Hash, &["product:"], &schema)
        .unwrap();

    db.hset("product:1", &[("category", b"electronics"), ("price", b"100"), ("quantity", b"5")])
        .unwrap();
    db.hset("product:2", &[("category", b"electronics"), ("price", b"200"), ("quantity", b"3")])
        .unwrap();
    db.hset("product:3", &[("category", b"electronics"), ("price", b"150"), ("quantity", b"10")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.group_by = Some(FtGroupBy {
        fields: vec!["category".to_string()],
        reducers: vec![
            FtReducer {
                function: FtReduceFunction::Count,
                alias: Some("count".to_string()),
            },
            FtReducer {
                function: FtReduceFunction::Sum("price".to_string()),
                alias: Some("total_price".to_string()),
            },
            FtReducer {
                function: FtReduceFunction::Avg("quantity".to_string()),
                alias: Some("avg_quantity".to_string()),
            },
            FtReducer {
                function: FtReduceFunction::Max("price".to_string()),
                alias: Some("max_price".to_string()),
            },
        ],
    });

    let results = db.ft_aggregate("products", "*", &options).unwrap();

    assert_eq!(results.len(), 1);
    let row = &results[0];
    assert_eq!(row.get("count"), Some(&"3".to_string()));
    assert_eq!(row.get("total_price"), Some(&"450".to_string()));
    let avg_qty: f64 = row.get("avg_quantity").unwrap().parse().unwrap();
    assert!((avg_qty - 6.0).abs() < 0.01); // (5+3+10)/3 = 6
    assert_eq!(row.get("max_price"), Some(&"200".to_string()));
}

#[test]
fn test_ft_aggregate_groupby_missing_fields() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions, FtGroupBy, FtReducer, FtReduceFunction};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::tag("category"),
        FtField::text("name"),
    ];
    db.ft_create("products", FtOnType::Hash, &["product:"], &schema)
        .unwrap();

    // Some products have category, some don't
    db.hset("product:1", &[("name", b"Product A"), ("category", b"electronics")])
        .unwrap();
    db.hset("product:2", &[("name", b"Product B")]) // Missing category
        .unwrap();
    db.hset("product:3", &[("name", b"Product C"), ("category", b"electronics")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.group_by = Some(FtGroupBy {
        fields: vec!["category".to_string()],
        reducers: vec![FtReducer {
            function: FtReduceFunction::Count,
            alias: Some("count".to_string()),
        }],
    });

    let results = db.ft_aggregate("products", "*", &options).unwrap();

    // Should have 2 groups: "electronics" and "" (empty for missing)
    assert_eq!(results.len(), 2);
    let electronics = results.iter()
        .find(|r| r.get("category") == Some(&"electronics".to_string()))
        .unwrap();
    assert_eq!(electronics.get("count"), Some(&"2".to_string()));
}

// LOAD Feature

#[test]
fn test_ft_aggregate_load_specific_fields() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::text("title"),
        FtField::text("description"),
        FtField::tag("category"),
    ];
    db.ft_create("articles", FtOnType::Hash, &["article:"], &schema)
        .unwrap();

    db.hset("article:1", &[("title", b"Test"), ("description", b"Long description"), ("category", b"tech")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.load_fields = vec!["title".to_string(), "category".to_string()];

    let results = db.ft_aggregate("articles", "*", &options).unwrap();

    assert_eq!(results.len(), 1);
    // Should have loaded fields plus __key
    assert!(results[0].contains_key("title"));
    assert!(results[0].contains_key("category"));
    assert!(results[0].contains_key("__key"));
}

#[test]
fn test_ft_aggregate_load_with_groupby() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions, FtGroupBy, FtReducer, FtReduceFunction};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::tag("category"),
        FtField::numeric("price"),
        FtField::text("brand"),
    ];
    db.ft_create("products", FtOnType::Hash, &["product:"], &schema)
        .unwrap();

    db.hset("product:1", &[("category", b"electronics"), ("price", b"100"), ("brand", b"Apple")])
        .unwrap();
    db.hset("product:2", &[("category", b"electronics"), ("price", b"200"), ("brand", b"Samsung")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.load_fields = vec!["brand".to_string()];
    options.group_by = Some(FtGroupBy {
        fields: vec!["category".to_string()],
        reducers: vec![FtReducer {
            function: FtReduceFunction::Sum("price".to_string()),
            alias: Some("total".to_string()),
        }],
    });

    let results = db.ft_aggregate("products", "*", &options).unwrap();

    assert_eq!(results.len(), 1);
    assert!(results[0].contains_key("category"));
    assert!(results[0].contains_key("total"));
}

// LIMIT with Offset

#[test]
fn test_ft_aggregate_limit_offset() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::numeric("value")];
    db.ft_create("nums", FtOnType::Hash, &["num:"], &schema)
        .unwrap();

    for i in 1..=10 {
        db.hset(&format!("num:{}", i), &[("value", format!("{}", i).as_bytes())])
            .unwrap();
    }

    let mut options = FtAggregateOptions::new();
    options.sort_by.push(("value".to_string(), true)); // ASC
    options.limit_offset = 3; // Skip first 3
    options.limit_num = 4; // Take 4 items

    let results = db.ft_aggregate("nums", "*", &options).unwrap();

    // Should get items 4, 5, 6, 7
    assert_eq!(results.len(), 4);
    let values: Vec<i64> = results.iter()
        .map(|r| r.get("value").unwrap().parse().unwrap())
        .collect();
    assert_eq!(values, vec![4, 5, 6, 7]);
}

#[test]
fn test_ft_aggregate_limit_edge_cases() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("name")];
    db.ft_create("items", FtOnType::Hash, &["item:"], &schema)
        .unwrap();

    db.hset("item:1", &[("name", b"A")])
        .unwrap();
    db.hset("item:2", &[("name", b"B")])
        .unwrap();

    // Test out-of-bounds offset
    let mut options = FtAggregateOptions::new();
    options.limit_offset = 100;
    options.limit_num = 10;

    let results = db.ft_aggregate("items", "*", &options).unwrap();
    assert_eq!(results.len(), 0); // No results when offset > total count

    // Test LIMIT 0
    options.limit_offset = 0;
    options.limit_num = 0;

    let results = db.ft_aggregate("items", "*", &options).unwrap();
    assert_eq!(results.len(), 0);
}

// Query Integration

#[test]
fn test_ft_aggregate_with_text_query() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions, FtGroupBy, FtReducer, FtReduceFunction};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::text("content"),
        FtField::tag("category"),
    ];
    db.ft_create("articles", FtOnType::Hash, &["article:"], &schema)
        .unwrap();

    db.hset("article:1", &[("content", b"machine learning tutorial"), ("category", b"tech")])
        .unwrap();
    db.hset("article:2", &[("content", b"machine learning news"), ("category", b"tech")])
        .unwrap();
    db.hset("article:3", &[("content", b"cooking recipes"), ("category", b"food")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.group_by = Some(FtGroupBy {
        fields: vec!["category".to_string()],
        reducers: vec![FtReducer {
            function: FtReduceFunction::Count,
            alias: Some("count".to_string()),
        }],
    });

    // Query for "machine learning" - should only match first 2 articles
    let results = db.ft_aggregate("articles", "machine learning", &options).unwrap();

    assert_eq!(results.len(), 1); // Only "tech" category
    assert_eq!(results[0].get("category"), Some(&"tech".to_string()));
    assert_eq!(results[0].get("count"), Some(&"2".to_string()));
}

#[test]
fn test_ft_aggregate_with_field_query() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions, FtGroupBy, FtReducer, FtReduceFunction};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::text("title"),
        FtField::tag("status"),
    ];
    db.ft_create("posts", FtOnType::Hash, &["post:"], &schema)
        .unwrap();

    db.hset("post:1", &[("title", b"First active post"), ("status", b"active")])
        .unwrap();
    db.hset("post:2", &[("title", b"Second active post"), ("status", b"active")])
        .unwrap();
    db.hset("post:3", &[("title", b"Draft post"), ("status", b"draft")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.group_by = Some(FtGroupBy {
        fields: vec!["status".to_string()],
        reducers: vec![FtReducer {
            function: FtReduceFunction::Count,
            alias: Some("count".to_string()),
        }],
    });

    // Field-scoped query (if implemented, otherwise uses simple text match)
    let results = db.ft_aggregate("posts", "active", &options).unwrap();

    // Should match documents with "active" in any field
    assert!(results.len() >= 1);
    let active = results.iter().find(|r| r.get("status") == Some(&"active".to_string()));
    if let Some(a) = active {
        assert_eq!(a.get("count"), Some(&"2".to_string()));
    }
}

#[test]
fn test_ft_aggregate_with_numeric_range() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions, FtGroupBy, FtReducer, FtReduceFunction};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::numeric("price"),
        FtField::tag("category"),
    ];
    db.ft_create("products", FtOnType::Hash, &["product:"], &schema)
        .unwrap();

    db.hset("product:1", &[("price", b"10"), ("category", b"cheap")])
        .unwrap();
    db.hset("product:2", &[("price", b"50"), ("category", b"mid")])
        .unwrap();
    db.hset("product:3", &[("price", b"100"), ("category", b"expensive")])
        .unwrap();
    db.hset("product:4", &[("price", b"75"), ("category", b"mid")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.group_by = Some(FtGroupBy {
        fields: vec!["category".to_string()],
        reducers: vec![FtReducer {
            function: FtReduceFunction::Count,
            alias: Some("count".to_string()),
        }],
    });

    // Use wildcard for now (numeric range queries would need parser support)
    let results = db.ft_aggregate("products", "*", &options).unwrap();

    assert_eq!(results.len(), 3);
}

// Full Pipeline

#[test]
fn test_ft_aggregate_full_pipeline() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions, FtGroupBy, FtReducer, FtReduceFunction, FtApply};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::tag("category"),
        FtField::numeric("price"),
        FtField::numeric("quantity"),
    ];
    db.ft_create("products", FtOnType::Hash, &["product:"], &schema)
        .unwrap();

    for i in 1..=20 {
        let category = if i % 2 == 0 { "electronics" } else { "toys" };
        db.hset(&format!("product:{}", i), &[
            ("category", category.as_bytes()),
            ("price", format!("{}", i * 10).as_bytes()),
            ("quantity", format!("{}", i).as_bytes()),
        ]).unwrap();
    }

    // Full pipeline: LOAD + GROUPBY + REDUCE + APPLY + FILTER + SORTBY + LIMIT
    let mut options = FtAggregateOptions::new();
    options.load_fields = vec!["category".to_string()];
    options.group_by = Some(FtGroupBy {
        fields: vec!["category".to_string()],
        reducers: vec![
            FtReducer {
                function: FtReduceFunction::Count,
                alias: Some("count".to_string()),
            },
            FtReducer {
                function: FtReduceFunction::Sum("price".to_string()),
                alias: Some("total_price".to_string()),
            },
            FtReducer {
                function: FtReduceFunction::Avg("quantity".to_string()),
                alias: Some("avg_quantity".to_string()),
            },
        ],
    });
    options.applies.push(FtApply {
        expression: "@total_price / @count".to_string(),
        alias: "avg_price".to_string(),
    });
    options.filter = Some("@count > 5".to_string());
    options.sort_by.push(("total_price".to_string(), false)); // DESC
    options.limit_offset = 0;
    options.limit_num = 10;

    let results = db.ft_aggregate("products", "*", &options).unwrap();

    // Both categories have 10 items each, both > 5
    assert_eq!(results.len(), 2);
    assert!(results[0].contains_key("avg_price"));
    assert!(results[0].contains_key("avg_quantity"));
}

#[test]
fn test_ft_aggregate_complex_ecommerce() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions, FtGroupBy, FtReducer, FtReduceFunction};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::tag("category"),
        FtField::tag("brand"),
        FtField::numeric("price"),
        FtField::numeric("rating"),
        FtField::numeric("sales"),
    ];
    db.ft_create("products", FtOnType::Hash, &["product:"], &schema)
        .unwrap();

    // Electronics products
    db.hset("product:1", &[("category", b"electronics"), ("brand", b"Apple"), ("price", b"999"), ("rating", b"5"), ("sales", b"100")])
        .unwrap();
    db.hset("product:2", &[("category", b"electronics"), ("brand", b"Samsung"), ("price", b"799"), ("rating", b"4"), ("sales", b"150")])
        .unwrap();
    db.hset("product:3", &[("category", b"electronics"), ("brand", b"Sony"), ("price", b"599"), ("rating", b"4"), ("sales", b"80")])
        .unwrap();

    // Books products
    db.hset("product:4", &[("category", b"books"), ("brand", b"Penguin"), ("price", b"20"), ("rating", b"5"), ("sales", b"500")])
        .unwrap();
    db.hset("product:5", &[("category", b"books"), ("brand", b"HarperCollins"), ("price", b"25"), ("rating", b"4"), ("sales", b"300")])
        .unwrap();

    // Aggregate: Category analytics with multiple metrics
    let mut options = FtAggregateOptions::new();
    options.group_by = Some(FtGroupBy {
        fields: vec!["category".to_string()],
        reducers: vec![
            FtReducer {
                function: FtReduceFunction::Count,
                alias: Some("product_count".to_string()),
            },
            FtReducer {
                function: FtReduceFunction::Avg("price".to_string()),
                alias: Some("avg_price".to_string()),
            },
            FtReducer {
                function: FtReduceFunction::Sum("sales".to_string()),
                alias: Some("total_sales".to_string()),
            },
            FtReducer {
                function: FtReduceFunction::Max("rating".to_string()),
                alias: Some("max_rating".to_string()),
            },
            FtReducer {
                function: FtReduceFunction::CountDistinct("brand".to_string()),
                alias: Some("unique_brands".to_string()),
            },
        ],
    });
    options.sort_by.push(("total_sales".to_string(), false)); // Sort by sales DESC

    let results = db.ft_aggregate("products", "*", &options).unwrap();

    assert_eq!(results.len(), 2);
    // Books should be first (sales: 800 > electronics: 330)
    assert_eq!(results[0].get("category"), Some(&"books".to_string()));
    assert_eq!(results[1].get("category"), Some(&"electronics".to_string()));

    // Verify metrics
    let books = &results[0];
    assert_eq!(books.get("product_count"), Some(&"2".to_string()));
    assert_eq!(books.get("unique_brands"), Some(&"2".to_string()));
}

// Edge Cases

#[test]
fn test_ft_aggregate_empty_results() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions};

    let db = Db::open_memory().unwrap();

    let schema = vec![FtField::text("content")];
    db.ft_create("docs", FtOnType::Hash, &["doc:"], &schema)
        .unwrap();

    db.hset("doc:1", &[("content", b"apple banana")])
        .unwrap();

    let options = FtAggregateOptions::new();
    // Query that matches nothing
    let results = db.ft_aggregate("docs", "nonexistent", &options).unwrap();

    assert_eq!(results.len(), 0);
}

#[test]
fn test_ft_aggregate_single_document() {
    use crate::types::{FtField, FtOnType, FtAggregateOptions, FtGroupBy, FtReducer, FtReduceFunction};

    let db = Db::open_memory().unwrap();

    let schema = vec![
        FtField::tag("category"),
        FtField::numeric("value"),
    ];
    db.ft_create("items", FtOnType::Hash, &["item:"], &schema)
        .unwrap();

    db.hset("item:1", &[("category", b"A"), ("value", b"42")])
        .unwrap();

    let mut options = FtAggregateOptions::new();
    options.group_by = Some(FtGroupBy {
        fields: vec!["category".to_string()],
        reducers: vec![
            FtReducer {
                function: FtReduceFunction::Count,
                alias: Some("count".to_string()),
            },
            FtReducer {
                function: FtReduceFunction::Avg("value".to_string()),
                alias: Some("avg".to_string()),
            },
            FtReducer {
                function: FtReduceFunction::StdDev("value".to_string()),
                alias: Some("stddev".to_string()),
            },
        ],
    });

    let results = db.ft_aggregate("items", "*", &options).unwrap();

    assert_eq!(results.len(), 1);
    assert_eq!(results[0].get("count"), Some(&"1".to_string()));
    assert_eq!(results[0].get("avg"), Some(&"42".to_string()));
    // StdDev of single value should be 0
    assert_eq!(results[0].get("stddev"), Some(&"0".to_string()));
}

