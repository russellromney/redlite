//! RediSearch command handlers

use crate::db::Db;
use crate::resp::RespValue;

// --- Session 23: RediSearch-compatible FT.* command handlers ---

use crate::types::{FtField, FtFieldType, FtOnType, FtSearchOptions};

/// FT.CREATE index ON HASH|JSON PREFIX n prefix... SCHEMA field type...
pub(crate) fn cmd_ft_create(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // FT.CREATE index ON HASH|JSON [PREFIX count prefix...] SCHEMA field type [SORTABLE] ...
    if args.len() < 5 {
        return RespValue::error("wrong number of arguments for 'FT.CREATE' command");
    }

    let name = match std::str::from_utf8(&args[0]) {
        Ok(n) => n,
        Err(_) => return RespValue::error("invalid index name"),
    };

    // Parse ON HASH|JSON
    let on_keyword = match std::str::from_utf8(&args[1]) {
        Ok(s) => s.to_uppercase(),
        Err(_) => return RespValue::error("invalid ON keyword"),
    };
    if on_keyword != "ON" {
        return RespValue::error("expected ON keyword");
    }

    let on_type = match std::str::from_utf8(&args[2]) {
        Ok(s) => match FtOnType::from_str(s) {
            Some(t) => t,
            None => return RespValue::error("ON type must be HASH or JSON"),
        },
        Err(_) => return RespValue::error("invalid ON type"),
    };

    // Parse remaining args for PREFIX and SCHEMA
    let mut i = 3;
    let mut prefixes: Vec<&str> = Vec::new();
    let mut schema: Vec<FtField> = Vec::new();
    let mut in_schema = false;

    while i < args.len() {
        let arg = match std::str::from_utf8(&args[i]) {
            Ok(s) => s.to_uppercase(),
            Err(_) => {
                i += 1;
                continue;
            }
        };

        if arg == "PREFIX" {
            // PREFIX count prefix1 prefix2 ...
            i += 1;
            if i >= args.len() {
                return RespValue::error("PREFIX requires count");
            }
            let count: usize = match std::str::from_utf8(&args[i])
                .ok()
                .and_then(|s| s.parse().ok())
            {
                Some(c) => c,
                None => return RespValue::error("PREFIX count must be an integer"),
            };
            i += 1;
            for _ in 0..count {
                if i >= args.len() {
                    return RespValue::error("not enough prefix values");
                }
                match std::str::from_utf8(&args[i]) {
                    Ok(p) => prefixes.push(p),
                    Err(_) => return RespValue::error("invalid prefix"),
                };
                i += 1;
            }
        } else if arg == "SCHEMA" {
            in_schema = true;
            i += 1;
        } else if in_schema {
            // Parse field definition: name type [SORTABLE] [NOINDEX] ...
            let field_name = match std::str::from_utf8(&args[i]) {
                Ok(n) => n,
                Err(_) => return RespValue::error("invalid field name"),
            };
            i += 1;
            if i >= args.len() {
                return RespValue::error("field type required");
            }
            let field_type = match std::str::from_utf8(&args[i]) {
                Ok(s) => match FtFieldType::from_str(s) {
                    Some(t) => t,
                    None => return RespValue::error(format!("unknown field type: {}", s)),
                },
                Err(_) => return RespValue::error("invalid field type"),
            };
            i += 1;

            let mut field = FtField::new(field_name, field_type.clone());

            // For VECTOR fields, parse algorithm and attributes
            if matches!(field_type, FtFieldType::Vector) {
                use crate::types::{FtVectorAlgorithm, FtDistanceMetric, FtVectorOptions};

                // Parse algorithm (FLAT or HNSW)
                if i >= args.len() {
                    return RespValue::error("VECTOR field requires algorithm (FLAT or HNSW)");
                }
                let alg_str = match std::str::from_utf8(&args[i]) {
                    Ok(s) => s.to_uppercase(),
                    Err(_) => return RespValue::error("invalid algorithm"),
                };
                let algorithm = match FtVectorAlgorithm::from_str(&alg_str) {
                    Some(a) => a,
                    None => return RespValue::error(format!("unknown algorithm: {}", alg_str)),
                };
                i += 1;

                // Parse attribute count
                if i >= args.len() {
                    return RespValue::error("VECTOR field requires attribute count");
                }
                let attr_count: usize = match std::str::from_utf8(&args[i])
                    .ok()
                    .and_then(|s| s.parse().ok())
                {
                    Some(c) => c,
                    None => return RespValue::error("VECTOR attribute count must be integer"),
                };
                i += 1;

                // Initialize vector options
                let mut vec_opts = FtVectorOptions {
                    algorithm,
                    dim: 0,
                    distance_metric: FtDistanceMetric::Cosine,
                    data_type: "FLOAT32".to_string(),
                    m: None,
                    ef_construction: None,
                    ef_runtime: None,
                    initial_cap: None,
                };

                // Parse attribute pairs
                let mut attrs_parsed = 0;
                while attrs_parsed < attr_count && i + 1 < args.len() {
                    let attr_name = match std::str::from_utf8(&args[i]) {
                        Ok(s) => s.to_uppercase(),
                        Err(_) => break,
                    };
                    let attr_val = match std::str::from_utf8(&args[i + 1]) {
                        Ok(s) => s,
                        Err(_) => break,
                    };

                    match attr_name.as_str() {
                        "TYPE" => vec_opts.data_type = attr_val.to_uppercase(),
                        "DIM" => {
                            if let Ok(d) = attr_val.parse::<u32>() {
                                vec_opts.dim = d;
                            }
                        }
                        "DISTANCE_METRIC" => {
                            if let Some(m) = FtDistanceMetric::from_str(attr_val) {
                                vec_opts.distance_metric = m;
                            }
                        }
                        "M" => vec_opts.m = attr_val.parse().ok(),
                        "EF_CONSTRUCTION" => vec_opts.ef_construction = attr_val.parse().ok(),
                        "EF_RUNTIME" => vec_opts.ef_runtime = attr_val.parse().ok(),
                        "INITIAL_CAP" => vec_opts.initial_cap = attr_val.parse().ok(),
                        _ => {}
                    }

                    i += 2;
                    attrs_parsed += 2; // Each attr is name + value = 2 items
                }

                if vec_opts.dim == 0 {
                    return RespValue::error("VECTOR field requires DIM attribute");
                }

                field.vector_options = Some(vec_opts);
            }

            // Parse other field options (for non-VECTOR fields or additional options)
            while i < args.len() {
                let opt = match std::str::from_utf8(&args[i]) {
                    Ok(s) => s.to_uppercase(),
                    Err(_) => break,
                };
                match opt.as_str() {
                    "SORTABLE" => {
                        field.sortable = true;
                        i += 1;
                    }
                    "NOINDEX" => {
                        field.noindex = true;
                        i += 1;
                    }
                    "NOSTEM" => {
                        field.nostem = true;
                        i += 1;
                    }
                    "WEIGHT" => {
                        i += 1;
                        if i < args.len() {
                            if let Some(w) = std::str::from_utf8(&args[i])
                                .ok()
                                .and_then(|s| s.parse::<f64>().ok())
                            {
                                field.weight = w;
                            }
                            i += 1;
                        }
                    }
                    "SEPARATOR" => {
                        i += 1;
                        if i < args.len() {
                            if let Some(c) = std::str::from_utf8(&args[i])
                                .ok()
                                .and_then(|s| s.chars().next())
                            {
                                field.separator = c;
                            }
                            i += 1;
                        }
                    }
                    "CASESENSITIVE" => {
                        field.case_sensitive = true;
                        i += 1;
                    }
                    // If we hit another field type keyword, it's the next field
                    _ if FtFieldType::from_str(&opt).is_some()
                        || opt == "AS"
                        || opt == "PREFIX" =>
                    {
                        break
                    }
                    // If this looks like a new field name (next word after type), break
                    _ => break,
                }
            }
            schema.push(field);
        } else {
            i += 1;
        }
    }

    if schema.is_empty() {
        return RespValue::error("SCHEMA required with at least one field");
    }

    match db.ft_create(name, on_type, &prefixes, &schema) {
        Ok(()) => RespValue::ok(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// FT.DROPINDEX index [DD]
pub(crate) fn cmd_ft_dropindex(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'FT.DROPINDEX' command");
    }

    let name = match std::str::from_utf8(&args[0]) {
        Ok(n) => n,
        Err(_) => return RespValue::error("invalid index name"),
    };

    let delete_docs = args
        .get(1)
        .and_then(|a| std::str::from_utf8(a).ok())
        .map(|s| s.to_uppercase() == "DD")
        .unwrap_or(false);

    match db.ft_dropindex(name, delete_docs) {
        Ok(true) => RespValue::ok(),
        Ok(false) => RespValue::error("Unknown index name"),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// FT._LIST
pub(crate) fn cmd_ft_list(db: &Db) -> RespValue {
    match db.ft_list() {
        Ok(indexes) => {
            let resp: Vec<RespValue> = indexes
                .into_iter()
                .map(|name| RespValue::BulkString(Some(name.into_bytes())))
                .collect();
            RespValue::Array(Some(resp))
        }
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// FT.INFO index
pub(crate) fn cmd_ft_info(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'FT.INFO' command");
    }

    let name = match std::str::from_utf8(&args[0]) {
        Ok(n) => n,
        Err(_) => return RespValue::error("invalid index name"),
    };

    match db.ft_info(name) {
        Ok(Some(info)) => {
            let schema_resp: Vec<RespValue> = info
                .schema
                .iter()
                .flat_map(|f| {
                    let mut field_info = vec![
                        RespValue::BulkString(Some(f.name.as_bytes().to_vec())),
                        RespValue::BulkString(Some(b"type".to_vec())),
                        RespValue::BulkString(Some(f.field_type.as_str().as_bytes().to_vec())),
                    ];
                    if f.sortable {
                        field_info.push(RespValue::BulkString(Some(b"SORTABLE".to_vec())));
                    }
                    if f.noindex {
                        field_info.push(RespValue::BulkString(Some(b"NOINDEX".to_vec())));
                    }
                    field_info
                })
                .collect();

            let prefixes_resp: Vec<RespValue> = info
                .prefixes
                .iter()
                .map(|p| RespValue::BulkString(Some(p.as_bytes().to_vec())))
                .collect();

            RespValue::Array(Some(vec![
                RespValue::BulkString(Some(b"index_name".to_vec())),
                RespValue::BulkString(Some(info.name.into_bytes())),
                RespValue::BulkString(Some(b"index_options".to_vec())),
                RespValue::Array(Some(vec![])),
                RespValue::BulkString(Some(b"index_definition".to_vec())),
                RespValue::Array(Some(vec![
                    RespValue::BulkString(Some(b"key_type".to_vec())),
                    RespValue::BulkString(Some(info.on_type.as_str().as_bytes().to_vec())),
                    RespValue::BulkString(Some(b"prefixes".to_vec())),
                    RespValue::Array(Some(prefixes_resp)),
                ])),
                RespValue::BulkString(Some(b"attributes".to_vec())),
                RespValue::Array(Some(schema_resp)),
                RespValue::BulkString(Some(b"num_docs".to_vec())),
                RespValue::Integer(info.num_docs),
                RespValue::BulkString(Some(b"num_terms".to_vec())),
                RespValue::Integer(info.num_terms),
                RespValue::BulkString(Some(b"num_records".to_vec())),
                RespValue::Integer(info.num_records),
            ]))
        }
        Ok(None) => RespValue::error("Unknown index name"),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// FT.ALTER index ADD field type [options]
pub(crate) fn cmd_ft_alter(db: &Db, args: &[Vec<u8>]) -> RespValue {
    // FT.ALTER index [SKIPINITIALSCAN] SCHEMA ADD field type [options]
    if args.len() < 4 {
        return RespValue::error("wrong number of arguments for 'FT.ALTER' command");
    }

    let name = match std::str::from_utf8(&args[0]) {
        Ok(n) => n,
        Err(_) => return RespValue::error("invalid index name"),
    };

    // Find SCHEMA ADD
    let mut i = 1;
    while i < args.len() {
        let arg = match std::str::from_utf8(&args[i]) {
            Ok(s) => s.to_uppercase(),
            Err(_) => {
                i += 1;
                continue;
            }
        };
        if arg == "SCHEMA" {
            break;
        }
        i += 1;
    }

    i += 1; // skip SCHEMA
    if i >= args.len() {
        return RespValue::error("expected ADD after SCHEMA");
    }

    let add_keyword = match std::str::from_utf8(&args[i]) {
        Ok(s) => s.to_uppercase(),
        Err(_) => return RespValue::error("invalid ADD keyword"),
    };
    if add_keyword != "ADD" {
        return RespValue::error("expected ADD after SCHEMA");
    }
    i += 1;

    if i + 1 >= args.len() {
        return RespValue::error("field name and type required");
    }

    let field_name = match std::str::from_utf8(&args[i]) {
        Ok(n) => n,
        Err(_) => return RespValue::error("invalid field name"),
    };
    i += 1;

    let field_type = match std::str::from_utf8(&args[i]) {
        Ok(s) => match FtFieldType::from_str(s) {
            Some(t) => t,
            None => return RespValue::error(format!("unknown field type: {}", s)),
        },
        Err(_) => return RespValue::error("invalid field type"),
    };
    i += 1;

    let mut field = FtField::new(field_name, field_type);

    // Parse optional field modifiers
    while i < args.len() {
        let opt = match std::str::from_utf8(&args[i]) {
            Ok(s) => s.to_uppercase(),
            Err(_) => break,
        };
        match opt.as_str() {
            "SORTABLE" => field.sortable = true,
            "NOINDEX" => field.noindex = true,
            "NOSTEM" => field.nostem = true,
            "CASESENSITIVE" => field.case_sensitive = true,
            _ => {}
        }
        i += 1;
    }

    match db.ft_alter(name, field) {
        Ok(()) => RespValue::ok(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// FT.SEARCH index query [options]
pub(crate) fn cmd_ft_search(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'FT.SEARCH' command");
    }

    let index_name = match std::str::from_utf8(&args[0]) {
        Ok(n) => n,
        Err(_) => return RespValue::error("invalid index name"),
    };

    let query = match std::str::from_utf8(&args[1]) {
        Ok(q) => q,
        Err(_) => return RespValue::error("invalid query"),
    };

    // Parse options
    let mut options = FtSearchOptions::new();
    let mut i = 2;
    while i < args.len() {
        let opt = match std::str::from_utf8(&args[i]) {
            Ok(s) => s.to_uppercase(),
            Err(_) => {
                i += 1;
                continue;
            }
        };
        match opt.as_str() {
            "NOCONTENT" => options.nocontent = true,
            "VERBATIM" => options.verbatim = true,
            "NOSTOPWORDS" => options.nostopwords = true,
            "WITHSCORES" => options.withscores = true,
            "WITHPAYLOADS" => options.withpayloads = true,
            "LIMIT" => {
                if i + 2 < args.len() {
                    options.limit_offset = std::str::from_utf8(&args[i + 1])
                        .ok()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0);
                    options.limit_num = std::str::from_utf8(&args[i + 2])
                        .ok()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(10);
                    i += 2;
                }
            }
            "SORTBY" => {
                if i + 1 < args.len() {
                    let field = std::str::from_utf8(&args[i + 1]).unwrap_or("");
                    let asc = args
                        .get(i + 2)
                        .and_then(|a| std::str::from_utf8(a).ok())
                        .map(|s| s.to_uppercase() != "DESC")
                        .unwrap_or(true);
                    options.sortby = Some((field.to_string(), asc));
                    i += 2;
                }
            }
            "RETURN" => {
                if i + 1 < args.len() {
                    let count: usize = std::str::from_utf8(&args[i + 1])
                        .ok()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0);
                    i += 2;
                    for _ in 0..count {
                        if i < args.len() {
                            if let Ok(f) = std::str::from_utf8(&args[i]) {
                                options.return_fields.push(f.to_string());
                            }
                            i += 1;
                        }
                    }
                    continue;
                }
            }
            "INKEYS" => {
                if i + 1 < args.len() {
                    let count: usize = std::str::from_utf8(&args[i + 1])
                        .ok()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0);
                    i += 2;
                    for _ in 0..count {
                        if i < args.len() {
                            if let Ok(k) = std::str::from_utf8(&args[i]) {
                                options.inkeys.push(k.to_string());
                            }
                            i += 1;
                        }
                    }
                    continue;
                }
            }
            "INFIELDS" => {
                if i + 1 < args.len() {
                    let count: usize = std::str::from_utf8(&args[i + 1])
                        .ok()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0);
                    i += 2;
                    for _ in 0..count {
                        if i < args.len() {
                            if let Ok(f) = std::str::from_utf8(&args[i]) {
                                options.infields.push(f.to_string());
                            }
                            i += 1;
                        }
                    }
                    continue;
                }
            }
            "HIGHLIGHT" => {
                // HIGHLIGHT [FIELDS count field...] [TAGS open close]
                i += 1;
                // Default tags if none specified
                options.highlight_tags = Some(("<b>".to_string(), "</b>".to_string()));
                while i < args.len() {
                    let sub_opt = std::str::from_utf8(&args[i])
                        .unwrap_or("")
                        .to_uppercase();
                    match sub_opt.as_str() {
                        "FIELDS" => {
                            if i + 1 < args.len() {
                                let count: usize = std::str::from_utf8(&args[i + 1])
                                    .ok()
                                    .and_then(|s| s.parse().ok())
                                    .unwrap_or(0);
                                i += 2;
                                for _ in 0..count {
                                    if i < args.len() {
                                        if let Ok(f) = std::str::from_utf8(&args[i]) {
                                            options.highlight_fields.push(f.to_string());
                                        }
                                        i += 1;
                                    }
                                }
                            }
                        }
                        "TAGS" => {
                            if i + 2 < args.len() {
                                let open = std::str::from_utf8(&args[i + 1])
                                    .unwrap_or("<b>")
                                    .to_string();
                                let close = std::str::from_utf8(&args[i + 2])
                                    .unwrap_or("</b>")
                                    .to_string();
                                options.highlight_tags = Some((open, close));
                                i += 3;
                            } else {
                                i += 1;
                            }
                        }
                        _ => break, // Unknown sub-option, stop HIGHLIGHT parsing
                    }
                }
                continue;
            }
            "SUMMARIZE" => {
                // SUMMARIZE [FIELDS count field...] [LEN fragsize] [FRAGS numfrags] [SEPARATOR separator]
                i += 1;
                // Set defaults
                options.summarize_len = Some(20);
                options.summarize_frags = Some(3);
                options.summarize_separator = Some("...".to_string());
                while i < args.len() {
                    let sub_opt = std::str::from_utf8(&args[i])
                        .unwrap_or("")
                        .to_uppercase();
                    match sub_opt.as_str() {
                        "FIELDS" => {
                            if i + 1 < args.len() {
                                let count: usize = std::str::from_utf8(&args[i + 1])
                                    .ok()
                                    .and_then(|s| s.parse().ok())
                                    .unwrap_or(0);
                                i += 2;
                                for _ in 0..count {
                                    if i < args.len() {
                                        if let Ok(f) = std::str::from_utf8(&args[i]) {
                                            options.summarize_fields.push(f.to_string());
                                        }
                                        i += 1;
                                    }
                                }
                            }
                        }
                        "LEN" => {
                            if i + 1 < args.len() {
                                options.summarize_len = std::str::from_utf8(&args[i + 1])
                                    .ok()
                                    .and_then(|s| s.parse().ok());
                                i += 2;
                            } else {
                                i += 1;
                            }
                        }
                        "FRAGS" => {
                            if i + 1 < args.len() {
                                options.summarize_frags = std::str::from_utf8(&args[i + 1])
                                    .ok()
                                    .and_then(|s| s.parse().ok());
                                i += 2;
                            } else {
                                i += 1;
                            }
                        }
                        "SEPARATOR" => {
                            if i + 1 < args.len() {
                                options.summarize_separator =
                                    std::str::from_utf8(&args[i + 1]).ok().map(|s| s.to_string());
                                i += 2;
                            } else {
                                i += 1;
                            }
                        }
                        _ => break, // Unknown sub-option, stop SUMMARIZE parsing
                    }
                }
                continue;
            }
            "PARAMS" => {
                // PARAMS count key1 value1 key2 value2 ...
                // count is total items (each param is key + value = 2 items)
                if i + 1 < args.len() {
                    let count: usize = std::str::from_utf8(&args[i + 1])
                        .ok()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0);
                    i += 2;
                    // count is total items, so we read count/2 pairs
                    let num_pairs = count / 2;
                    for _ in 0..num_pairs {
                        if i + 1 < args.len() {
                            if let Ok(key) = std::str::from_utf8(&args[i]) {
                                // Value is kept as raw bytes (for binary vector data)
                                options.params.insert(key.to_string(), args[i + 1].clone());
                            }
                            i += 2;
                        }
                    }
                    continue;
                }
            }
            _ => {}
        }
        i += 1;
    }

    // Execute the search
    match db.ft_search(index_name, query, &options) {
        Ok((total, results)) => {
            let mut response = Vec::new();
            response.push(RespValue::Integer(total));

            for result in results {
                // Add key name
                response.push(RespValue::from_string(result.key.clone()));

                // Add score if requested
                if options.withscores {
                    response.push(RespValue::from_string(result.score.to_string()));
                }

                // Add fields if not NOCONTENT
                if !options.nocontent {
                    let mut field_values: Vec<RespValue> = Vec::new();
                    for (field_name, field_value) in &result.fields {
                        field_values.push(RespValue::from_string(field_name.clone()));
                        field_values.push(RespValue::BulkString(Some(field_value.clone())));
                    }
                    response.push(RespValue::Array(Some(field_values)));
                }
            }

            RespValue::Array(Some(response))
        }
        Err(e) => RespValue::error(&e.to_string()),
    }
}

/// FT.AGGREGATE index query [LOAD count field...] [GROUPBY n field... [REDUCE func n arg... [AS alias]]]
///                         [SORTBY n field [ASC|DESC]... [MAX num]] [APPLY expr [AS alias]] [FILTER expr] [LIMIT offset count]
pub(crate) fn cmd_ft_aggregate(db: &Db, args: &[Vec<u8>]) -> RespValue {
    use crate::types::{FtAggregateOptions, FtGroupBy, FtReducer, FtReduceFunction, FtApply};

    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'FT.AGGREGATE' command");
    }

    let index_name = match std::str::from_utf8(&args[0]) {
        Ok(n) => n,
        Err(_) => return RespValue::error("invalid index name"),
    };

    let query = match std::str::from_utf8(&args[1]) {
        Ok(q) => q,
        Err(_) => return RespValue::error("invalid query"),
    };

    // Parse options
    let mut options = FtAggregateOptions::new();
    let mut i = 2;

    while i < args.len() {
        let opt = match std::str::from_utf8(&args[i]) {
            Ok(s) => s.to_uppercase(),
            Err(_) => {
                i += 1;
                continue;
            }
        };

        match opt.as_str() {
            "LOAD" => {
                // LOAD count field...
                if i + 1 < args.len() {
                    let count: usize = std::str::from_utf8(&args[i + 1])
                        .ok()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0);
                    i += 2;
                    for _ in 0..count {
                        if i < args.len() {
                            if let Ok(f) = std::str::from_utf8(&args[i]) {
                                // Remove @ prefix if present
                                let field = f.strip_prefix('@').unwrap_or(f);
                                options.load_fields.push(field.to_string());
                            }
                            i += 1;
                        }
                    }
                    continue;
                }
            }
            "GROUPBY" => {
                // GROUPBY n field... [REDUCE func n arg... [AS alias]]...
                if i + 1 < args.len() {
                    let count: usize = std::str::from_utf8(&args[i + 1])
                        .ok()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0);
                    i += 2;

                    let mut fields = Vec::new();
                    for _ in 0..count {
                        if i < args.len() {
                            if let Ok(f) = std::str::from_utf8(&args[i]) {
                                let field = f.strip_prefix('@').unwrap_or(f);
                                fields.push(field.to_string());
                            }
                            i += 1;
                        }
                    }

                    let mut reducers = Vec::new();
                    // Parse REDUCE clauses
                    while i < args.len() {
                        let sub_opt = std::str::from_utf8(&args[i]).unwrap_or("").to_uppercase();
                        if sub_opt != "REDUCE" {
                            break;
                        }
                        i += 1; // consume REDUCE

                        if i >= args.len() {
                            break;
                        }

                        let func_name = std::str::from_utf8(&args[i]).unwrap_or("").to_uppercase();
                        i += 1;

                        // Parse arg count
                        let arg_count: usize = if i < args.len() {
                            std::str::from_utf8(&args[i])
                                .ok()
                                .and_then(|s| s.parse().ok())
                                .unwrap_or(0)
                        } else {
                            0
                        };
                        i += 1;

                        // Collect args
                        let mut func_args = Vec::new();
                        for _ in 0..arg_count {
                            if i < args.len() {
                                if let Ok(a) = std::str::from_utf8(&args[i]) {
                                    let arg = a.strip_prefix('@').unwrap_or(a);
                                    func_args.push(arg.to_string());
                                }
                                i += 1;
                            }
                        }

                        // Parse optional AS alias
                        let alias = if i + 1 < args.len() {
                            let next = std::str::from_utf8(&args[i]).unwrap_or("").to_uppercase();
                            if next == "AS" {
                                i += 1;
                                let a = std::str::from_utf8(&args[i]).ok().map(|s| s.to_string());
                                i += 1;
                                a
                            } else {
                                None
                            }
                        } else {
                            None
                        };

                        // Build reduce function
                        let function = match func_name.as_str() {
                            "COUNT" => FtReduceFunction::Count,
                            "COUNT_DISTINCT" => {
                                FtReduceFunction::CountDistinct(func_args.first().cloned().unwrap_or_default())
                            }
                            "COUNT_DISTINCTISH" => {
                                FtReduceFunction::CountDistinctIsh(func_args.first().cloned().unwrap_or_default())
                            }
                            "SUM" => FtReduceFunction::Sum(func_args.first().cloned().unwrap_or_default()),
                            "MIN" => FtReduceFunction::Min(func_args.first().cloned().unwrap_or_default()),
                            "MAX" => FtReduceFunction::Max(func_args.first().cloned().unwrap_or_default()),
                            "AVG" => FtReduceFunction::Avg(func_args.first().cloned().unwrap_or_default()),
                            "STDDEV" => FtReduceFunction::StdDev(func_args.first().cloned().unwrap_or_default()),
                            "TOLIST" => FtReduceFunction::ToList(func_args.first().cloned().unwrap_or_default()),
                            "FIRST_VALUE" => {
                                FtReduceFunction::FirstValue(func_args.first().cloned().unwrap_or_default())
                            }
                            _ => FtReduceFunction::Count, // Default to COUNT for unknown
                        };

                        reducers.push(FtReducer { function, alias });
                    }

                    options.group_by = Some(FtGroupBy { fields, reducers });
                    continue;
                }
            }
            "SORTBY" => {
                // SORTBY n field [ASC|DESC]... [MAX num]
                if i + 1 < args.len() {
                    let count: usize = std::str::from_utf8(&args[i + 1])
                        .ok()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0);
                    i += 2;

                    let mut j = 0;
                    while j < count && i < args.len() {
                        if let Ok(f) = std::str::from_utf8(&args[i]) {
                            let field = f.strip_prefix('@').unwrap_or(f).to_string();
                            i += 1;

                            // Check for ASC/DESC
                            let ascending = if i < args.len() {
                                let dir = std::str::from_utf8(&args[i]).unwrap_or("").to_uppercase();
                                if dir == "ASC" || dir == "DESC" {
                                    i += 1;
                                    j += 1; // ASC/DESC counts as part of the SORTBY args
                                    dir != "DESC"
                                } else {
                                    true
                                }
                            } else {
                                true
                            };

                            options.sort_by.push((field, ascending));
                        }
                        j += 1;
                    }

                    // Check for MAX
                    if i < args.len() {
                        let next = std::str::from_utf8(&args[i]).unwrap_or("").to_uppercase();
                        if next == "MAX" && i + 1 < args.len() {
                            options.sort_max = std::str::from_utf8(&args[i + 1])
                                .ok()
                                .and_then(|s| s.parse().ok());
                            i += 2;
                        }
                    }
                    continue;
                }
            }
            "APPLY" => {
                // APPLY expr [AS alias]
                if i + 1 < args.len() {
                    let expr = std::str::from_utf8(&args[i + 1]).unwrap_or("").to_string();
                    i += 2;

                    let alias = if i + 1 < args.len() {
                        let next = std::str::from_utf8(&args[i]).unwrap_or("").to_uppercase();
                        if next == "AS" {
                            i += 1;
                            let a = std::str::from_utf8(&args[i]).unwrap_or("").to_string();
                            i += 1;
                            a
                        } else {
                            format!("apply_{}", options.applies.len())
                        }
                    } else {
                        format!("apply_{}", options.applies.len())
                    };

                    options.applies.push(FtApply { expression: expr, alias });
                    continue;
                }
            }
            "FILTER" => {
                // FILTER expr
                if i + 1 < args.len() {
                    options.filter = std::str::from_utf8(&args[i + 1]).ok().map(|s| s.to_string());
                    i += 2;
                    continue;
                }
            }
            "LIMIT" => {
                if i + 2 < args.len() {
                    options.limit_offset = std::str::from_utf8(&args[i + 1])
                        .ok()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0);
                    options.limit_num = std::str::from_utf8(&args[i + 2])
                        .ok()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(10);
                    i += 3;
                    continue;
                }
            }
            _ => {}
        }
        i += 1;
    }

    // Execute the aggregation
    match db.ft_aggregate(index_name, query, &options) {
        Ok(rows) => {
            let mut response = Vec::new();
            response.push(RespValue::Integer(rows.len() as i64));

            for row in rows {
                let mut row_values: Vec<RespValue> = Vec::new();
                for (field, value) in row {
                    row_values.push(RespValue::from_string(field));
                    row_values.push(RespValue::from_string(value));
                }
                response.push(RespValue::Array(Some(row_values)));
            }

            RespValue::Array(Some(response))
        }
        Err(e) => RespValue::error(&e.to_string()),
    }
}

/// FT.ALIASADD alias index
pub(crate) fn cmd_ft_aliasadd(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'FT.ALIASADD' command");
    }

    let alias = match std::str::from_utf8(&args[0]) {
        Ok(a) => a,
        Err(_) => return RespValue::error("invalid alias"),
    };

    let index_name = match std::str::from_utf8(&args[1]) {
        Ok(n) => n,
        Err(_) => return RespValue::error("invalid index name"),
    };

    match db.ft_aliasadd(alias, index_name) {
        Ok(()) => RespValue::ok(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// FT.ALIASDEL alias
pub(crate) fn cmd_ft_aliasdel(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'FT.ALIASDEL' command");
    }

    let alias = match std::str::from_utf8(&args[0]) {
        Ok(a) => a,
        Err(_) => return RespValue::error("invalid alias"),
    };

    match db.ft_aliasdel(alias) {
        Ok(true) => RespValue::ok(),
        Ok(false) => RespValue::error("Alias does not exist"),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// FT.ALIASUPDATE alias index
pub(crate) fn cmd_ft_aliasupdate(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'FT.ALIASUPDATE' command");
    }

    let alias = match std::str::from_utf8(&args[0]) {
        Ok(a) => a,
        Err(_) => return RespValue::error("invalid alias"),
    };

    let index_name = match std::str::from_utf8(&args[1]) {
        Ok(n) => n,
        Err(_) => return RespValue::error("invalid index name"),
    };

    match db.ft_aliasupdate(alias, index_name) {
        Ok(()) => RespValue::ok(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// FT.SYNUPDATE index group_id term [term ...]
pub(crate) fn cmd_ft_synupdate(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'FT.SYNUPDATE' command");
    }

    let index_name = match std::str::from_utf8(&args[0]) {
        Ok(n) => n,
        Err(_) => return RespValue::error("invalid index name"),
    };

    let group_id = match std::str::from_utf8(&args[1]) {
        Ok(g) => g,
        Err(_) => return RespValue::error("invalid group id"),
    };

    let terms: Vec<&str> = match args[2..]
        .iter()
        .map(|t| std::str::from_utf8(t))
        .collect::<std::result::Result<Vec<_>, _>>()
    {
        Ok(t) => t,
        Err(_) => return RespValue::error("invalid term"),
    };

    match db.ft_synupdate(index_name, group_id, &terms) {
        Ok(()) => RespValue::ok(),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// FT.SYNDUMP index
pub(crate) fn cmd_ft_syndump(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'FT.SYNDUMP' command");
    }

    let index_name = match std::str::from_utf8(&args[0]) {
        Ok(n) => n,
        Err(_) => return RespValue::error("invalid index name"),
    };

    match db.ft_syndump(index_name) {
        Ok(groups) => {
            let mut resp: Vec<RespValue> = Vec::new();
            for (group_id, terms) in groups {
                resp.push(RespValue::BulkString(Some(group_id.into_bytes())));
                let terms_resp: Vec<RespValue> = terms
                    .into_iter()
                    .map(|t| RespValue::BulkString(Some(t.into_bytes())))
                    .collect();
                resp.push(RespValue::Array(Some(terms_resp)));
            }
            RespValue::Array(Some(resp))
        }
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// FT.SUGADD key string score [PAYLOAD payload]
pub(crate) fn cmd_ft_sugadd(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'FT.SUGADD' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let string = match std::str::from_utf8(&args[1]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid string"),
    };

    let score: f64 = match std::str::from_utf8(&args[2])
        .ok()
        .and_then(|s| s.parse().ok())
    {
        Some(s) => s,
        None => return RespValue::error("score must be a number"),
    };

    // Parse optional PAYLOAD
    let mut payload: Option<&str> = None;
    let mut i = 3;
    while i < args.len() {
        let opt = match std::str::from_utf8(&args[i]) {
            Ok(s) => s.to_uppercase(),
            Err(_) => {
                i += 1;
                continue;
            }
        };
        if opt == "PAYLOAD" && i + 1 < args.len() {
            payload = std::str::from_utf8(&args[i + 1]).ok();
            i += 2;
        } else {
            i += 1;
        }
    }

    match db.ft_sugadd(key, string, score, payload) {
        Ok(count) => RespValue::Integer(count),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// FT.SUGGET key prefix [FUZZY] [WITHSCORES] [WITHPAYLOADS] [MAX num]
pub(crate) fn cmd_ft_sugget(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'FT.SUGGET' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let prefix = match std::str::from_utf8(&args[1]) {
        Ok(p) => p,
        Err(_) => return RespValue::error("invalid prefix"),
    };

    let mut fuzzy = false;
    let mut with_scores = false;
    let mut with_payloads = false;
    let mut max: i64 = 5;

    let mut i = 2;
    while i < args.len() {
        let opt = match std::str::from_utf8(&args[i]) {
            Ok(s) => s.to_uppercase(),
            Err(_) => {
                i += 1;
                continue;
            }
        };
        match opt.as_str() {
            "FUZZY" => fuzzy = true,
            "WITHSCORES" => with_scores = true,
            "WITHPAYLOADS" => with_payloads = true,
            "MAX" => {
                if i + 1 < args.len() {
                    max = std::str::from_utf8(&args[i + 1])
                        .ok()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(5);
                    i += 1;
                }
            }
            _ => {}
        }
        i += 1;
    }

    match db.ft_sugget(key, prefix, fuzzy, max) {
        Ok(suggestions) => {
            let mut resp: Vec<RespValue> = Vec::new();
            for sug in suggestions {
                resp.push(RespValue::BulkString(Some(sug.string.into_bytes())));
                if with_scores {
                    resp.push(RespValue::BulkString(Some(
                        sug.score.to_string().into_bytes(),
                    )));
                }
                if with_payloads {
                    resp.push(match sug.payload {
                        Some(p) => RespValue::BulkString(Some(p.into_bytes())),
                        None => RespValue::null(),
                    });
                }
            }
            RespValue::Array(Some(resp))
        }
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// FT.SUGDEL key string
pub(crate) fn cmd_ft_sugdel(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'FT.SUGDEL' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    let string = match std::str::from_utf8(&args[1]) {
        Ok(s) => s,
        Err(_) => return RespValue::error("invalid string"),
    };

    match db.ft_sugdel(key, string) {
        Ok(true) => RespValue::Integer(1),
        Ok(false) => RespValue::Integer(0),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// FT.SUGLEN key
pub(crate) fn cmd_ft_suglen(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.is_empty() {
        return RespValue::error("wrong number of arguments for 'FT.SUGLEN' command");
    }

    let key = match std::str::from_utf8(&args[0]) {
        Ok(k) => k,
        Err(_) => return RespValue::error("invalid key"),
    };

    match db.ft_suglen(key) {
        Ok(count) => RespValue::Integer(count),
        Err(e) => RespValue::error(e.to_string()),
    }
}

/// FT.EXPLAIN index query
/// Returns the query execution plan as a nested array
pub(crate) fn cmd_ft_explain(_db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 2 {
        return RespValue::error("wrong number of arguments for 'FT.EXPLAIN' command");
    }

    let _index_name = match std::str::from_utf8(&args[0]) {
        Ok(n) => n,
        Err(_) => return RespValue::error("invalid index name"),
    };

    let query = match std::str::from_utf8(&args[1]) {
        Ok(q) => q,
        Err(_) => return RespValue::error("invalid query"),
    };

    match crate::search::explain_query(query, false) {
        Ok(nodes) => explain_nodes_to_resp(&nodes),
        Err(e) => RespValue::error(format!("Query parse error: {}", e)),
    }
}

/// Convert ExplainNode tree to RESP value
fn explain_nodes_to_resp(nodes: &[crate::search::ExplainNode]) -> RespValue {
    let mut result = Vec::new();
    for node in nodes {
        result.push(explain_node_to_resp(node));
    }
    if result.len() == 1 {
        result.remove(0)
    } else {
        RespValue::Array(Some(result))
    }
}

fn explain_node_to_resp(node: &crate::search::ExplainNode) -> RespValue {
    use crate::search::ExplainNode;

    match node {
        ExplainNode::Text(s) => RespValue::from_string(s.clone()),
        ExplainNode::Array(nodes) => {
            let inner: Vec<RespValue> = nodes.iter().map(explain_node_to_resp).collect();
            RespValue::Array(Some(inner))
        }
    }
}

/// FT.PROFILE index SEARCH|AGGREGATE query [options]
/// Returns the search results along with timing information
pub(crate) fn cmd_ft_profile(db: &Db, args: &[Vec<u8>]) -> RespValue {
    if args.len() < 3 {
        return RespValue::error("wrong number of arguments for 'FT.PROFILE' command");
    }

    let index_name = match std::str::from_utf8(&args[0]) {
        Ok(n) => n,
        Err(_) => return RespValue::error("invalid index name"),
    };

    let profile_type = match std::str::from_utf8(&args[1]) {
        Ok(t) => t.to_uppercase(),
        Err(_) => return RespValue::error("invalid profile type"),
    };

    let query = match std::str::from_utf8(&args[2]) {
        Ok(q) => q,
        Err(_) => return RespValue::error("invalid query"),
    };

    // Only SEARCH is supported for now
    if profile_type != "SEARCH" {
        return RespValue::error("FT.PROFILE only supports SEARCH currently");
    }

    // Parse remaining options (same as FT.SEARCH)
    let mut options = FtSearchOptions::new();
    let mut i = 3;
    while i < args.len() {
        let opt = match std::str::from_utf8(&args[i]) {
            Ok(s) => s.to_uppercase(),
            Err(_) => {
                i += 1;
                continue;
            }
        };
        match opt.as_str() {
            "NOCONTENT" => options.nocontent = true,
            "VERBATIM" => options.verbatim = true,
            "NOSTOPWORDS" => options.nostopwords = true,
            "WITHSCORES" => options.withscores = true,
            "LIMIT" => {
                if i + 2 < args.len() {
                    options.limit_offset = std::str::from_utf8(&args[i + 1])
                        .ok()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0);
                    options.limit_num = std::str::from_utf8(&args[i + 2])
                        .ok()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(10);
                    i += 2;
                }
            }
            _ => {}
        }
        i += 1;
    }

    // Time the search
    let start = std::time::Instant::now();
    let result = db.ft_search(index_name, query, &options);
    let elapsed = start.elapsed();

    match result {
        Ok((total, results)) => {
            // Build results array (same format as FT.SEARCH)
            let mut results_array = Vec::new();
            results_array.push(RespValue::Integer(total));

            for r in results {
                results_array.push(RespValue::from_string(r.key.clone()));
                if options.withscores {
                    results_array.push(RespValue::from_string(r.score.to_string()));
                }
                if !options.nocontent {
                    let mut field_values: Vec<RespValue> = Vec::new();
                    for (field_name, field_value) in &r.fields {
                        field_values.push(RespValue::from_string(field_name.clone()));
                        field_values.push(RespValue::BulkString(Some(field_value.clone())));
                    }
                    results_array.push(RespValue::Array(Some(field_values)));
                }
            }

            // Build profile information
            let profile = vec![
                RespValue::from_string("Total profile time".to_string()),
                RespValue::from_string(format!("{:.3} ms", elapsed.as_secs_f64() * 1000.0)),
                RespValue::from_string("Parsing time".to_string()),
                RespValue::from_string("0.001 ms".to_string()), // Placeholder
                RespValue::from_string("Pipeline creation time".to_string()),
                RespValue::from_string("0.001 ms".to_string()), // Placeholder
                RespValue::from_string("Iterators created".to_string()),
                RespValue::Integer(1),
                RespValue::from_string("Results count".to_string()),
                RespValue::Integer(total),
            ];

            // Return [results, profile]
            RespValue::Array(Some(vec![
                RespValue::Array(Some(results_array)),
                RespValue::Array(Some(profile)),
            ]))
        }
        Err(e) => RespValue::error(&e.to_string()),
    }
}

