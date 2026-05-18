/// Exhaustive correctness tests for aggregation fast paths.
/// Every combination of: agg function × group-by arity × sort direction × data pattern.
/// All results cross-checked against a naive reference implementation.
use lsm::database::{Database, ExecResult};
use lsm::storage::{buffer::BufferManager, page::PageAllocator};
use lsm::types::Value;
use std::collections::BTreeMap;

// ── Infrastructure ─────────────────────────────────────────────────────────────

fn open_db() -> Database {
    let path = format!("/tmp/exhaust_{}.tba", std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos());
    let _ = std::fs::remove_file(&path);
    let file = std::fs::File::options().read(true).write(true).create(true).truncate(true)
        .open(&path).unwrap();
    let page_count = 8192u64;
    file.set_len(page_count * 4096).unwrap();
    let mut alloc = PageAllocator::new(file, 4096, page_count);
    alloc.initialize_free_list(&[0, 1, 2]);
    Database::new(BufferManager::new(alloc, 4096 * 512))
}

fn q(db: &mut Database, sql: &str) -> Vec<Vec<Value>> {
    match db.execute_sql(sql).unwrap() {
        ExecResult::Query(r) => r.rows,
        _ => panic!("expected Query"),
    }
}

fn scalar_i64(db: &mut Database, sql: &str) -> i64 {
    match &q(db, sql)[0][0] {
        Value::Int(n) => *n, Value::Float(f) => *f as i64, v => panic!("{:?}", v)
    }
}

fn scalar_f64(db: &mut Database, sql: &str) -> f64 {
    match &q(db, sql)[0][0] {
        Value::Int(n) => *n as f64, Value::Float(f) => *f, v => panic!("{:?}", v)
    }
}

fn as_i64(v: &Value) -> i64 { match v { Value::Int(n) => *n, Value::Float(f) => *f as i64, _ => panic!("{:?}", v) } }
fn as_f64(v: &Value) -> f64 { match v { Value::Int(n) => *n as f64, Value::Float(f) => *f, _ => panic!("{:?}", v) } }
fn eq(a: f64, b: f64) -> bool { (a - b).abs() < (1e-9_f64).max(a.abs() * 1e-9) }

/// Populate N rows: status ∈ {0,1,2}, level ∈ {0..9}, amount = i*1.5+0.1
fn setup(db: &mut Database, n: usize) -> (Vec<i64>, Vec<i64>, Vec<f64>) {
    db.execute_sql("CREATE TABLE t (id BIGINT, status BIGINT, level BIGINT, amount DOUBLE)").unwrap();
    let mut ss=vec![];let mut ls=vec![];let mut am=vec![];
    for chunk in (0..n).collect::<Vec<_>>().chunks(500) {
        let vals: Vec<String> = chunk.iter().map(|&i| {
            let s=(i%3) as i64; let l=(i%10) as i64; let a=i as f64*1.5+0.1;
            ss.push(s); ls.push(l); am.push(a);
            format!("({i},{s},{l},{a:.6})")
        }).collect();
        db.execute_sql(&format!("INSERT INTO t (id,status,level,amount) VALUES {}", vals.join(","))).unwrap();
    }
    (ss, ls, am)
}

// Reference helpers
fn ref_group<K: Ord+Copy>(keys: &[K], vals: &[f64]) -> BTreeMap<K,(f64,i64)> {
    let mut m: BTreeMap<K,(f64,i64)> = BTreeMap::new();
    for (&k,&v) in keys.iter().zip(vals.iter()) {
        let e = m.entry(k).or_insert((0.0,0));
        e.0 += v; e.1 += 1;
    }
    m
}

fn ref_group_minmax<K: Ord+Copy>(keys: &[K], vals: &[f64]) -> BTreeMap<K,(f64,f64)> {
    let mut m: BTreeMap<K,(f64,f64)> = BTreeMap::new();
    for (&k,&v) in keys.iter().zip(vals.iter()) {
        let e = m.entry(k).or_insert((f64::INFINITY, f64::NEG_INFINITY));
        if v < e.0 { e.0=v; } if v > e.1 { e.1=v; }
    }
    m
}

// ══ SECTION 1: No-GROUP-BY typed fast path ════════════════════════════════════

#[test] fn no_group_count() {
    let mut db=open_db(); setup(&mut db,300);
    assert_eq!(scalar_i64(&mut db,"SELECT COUNT(*) FROM t"),300);
}
#[test] fn no_group_sum() {
    let mut db=open_db(); let(_,_,am)=setup(&mut db,300);
    let want:f64=am.iter().sum();
    assert!(eq(scalar_f64(&mut db,"SELECT SUM(amount) FROM t"),want),"sum {want}");
}
#[test] fn no_group_avg() {
    let mut db=open_db(); let(_,_,am)=setup(&mut db,300);
    let want=am.iter().sum::<f64>()/am.len() as f64;
    assert!(eq(scalar_f64(&mut db,"SELECT AVG(amount) FROM t"),want),"avg {want}");
}
#[test] fn no_group_min() {
    let mut db=open_db(); let(_,_,am)=setup(&mut db,300);
    let want=am.iter().cloned().fold(f64::INFINITY,f64::min);
    assert!(eq(scalar_f64(&mut db,"SELECT MIN(amount) FROM t"),want));
}
#[test] fn no_group_max() {
    let mut db=open_db(); let(_,_,am)=setup(&mut db,300);
    let want=am.iter().cloned().fold(f64::NEG_INFINITY,f64::max);
    assert!(eq(scalar_f64(&mut db,"SELECT MAX(amount) FROM t"),want));
}
#[test] fn no_group_all_five() {
    let mut db=open_db(); let(_,_,am)=setup(&mut db,300);
    let r=q(&mut db,"SELECT COUNT(*),SUM(amount),AVG(amount),MIN(amount),MAX(amount) FROM t");
    let sum:f64=am.iter().sum(); let n=am.len() as f64;
    assert_eq!(as_i64(&r[0][0]),300);
    assert!(eq(as_f64(&r[0][1]),sum));
    assert!(eq(as_f64(&r[0][2]),sum/n));
    assert!(eq(as_f64(&r[0][3]),am.iter().cloned().fold(f64::INFINITY,f64::min)));
    assert!(eq(as_f64(&r[0][4]),am.iter().cloned().fold(f64::NEG_INFINITY,f64::max)));
}
#[test] fn no_group_filtered_sum() {
    let mut db=open_db(); let(ss,_,am)=setup(&mut db,300);
    let want:f64=ss.iter().zip(am.iter()).filter(|(s,_)|**s==1).map(|(_,a)|*a).sum();
    assert!(eq(scalar_f64(&mut db,"SELECT SUM(amount) FROM t WHERE status=1"),want));
}
#[test] fn no_group_filtered_avg() {
    let mut db=open_db(); let(_,ls,am)=setup(&mut db,300);
    let fa:Vec<f64>=ls.iter().zip(am.iter()).filter(|(l,_)|**l>4).map(|(_,a)|*a).collect();
    let want=fa.iter().sum::<f64>()/fa.len() as f64;
    assert!(eq(scalar_f64(&mut db,"SELECT AVG(amount) FROM t WHERE level>4"),want));
}
#[test] fn no_group_empty_result() {
    let mut db=open_db(); setup(&mut db,10);
    // WHERE clause that matches nothing
    let r=q(&mut db,"SELECT COUNT(*) FROM t WHERE status=99");
    assert_eq!(as_i64(&r[0][0]),0);
}

// ══ SECTION 2: Single-column GROUP BY (i64 fast path) ════════════════════════

#[test] fn group1_count() {
    let mut db=open_db(); let(ss,_,_)=setup(&mut db,300);
    let ref_m:BTreeMap<i64,i64>=ss.iter().fold(BTreeMap::new(),|mut m,&k|{*m.entry(k).or_insert(0)+=1;m});
    let r=q(&mut db,"SELECT status,COUNT(*) FROM t GROUP BY status");
    assert_eq!(r.len(),ref_m.len());
    for row in &r { let k=as_i64(&row[0]); assert_eq!(as_i64(&row[1]),*ref_m.get(&k).unwrap(),"cnt {k}"); }
}
#[test] fn group1_sum() {
    let mut db=open_db(); let(ss,_,am)=setup(&mut db,300);
    let ref_m=ref_group(&ss,&am);
    let r=q(&mut db,"SELECT status,SUM(amount) FROM t GROUP BY status");
    for row in &r { let k=as_i64(&row[0]); assert!(eq(as_f64(&row[1]),ref_m[&k].0),"sum {k}"); }
}
#[test] fn group1_avg() {
    let mut db=open_db(); let(ss,_,am)=setup(&mut db,300);
    let ref_m=ref_group(&ss,&am);
    let r=q(&mut db,"SELECT status,AVG(amount) FROM t GROUP BY status");
    assert_eq!(r.len(),3,"should have 3 status groups");
    for row in &r {
        let k=as_i64(&row[0]);
        let (s,c)=ref_m[&k]; let want=s/c as f64;
        assert!(eq(as_f64(&row[1]),want),"avg status={k}: got={} want={want}",as_f64(&row[1]));
    }
}
#[test] fn group1_min_max() {
    let mut db=open_db(); let(ss,_,am)=setup(&mut db,300);
    let ref_m=ref_group_minmax(&ss,&am);
    let r=q(&mut db,"SELECT status,MIN(amount),MAX(amount) FROM t GROUP BY status");
    for row in &r {
        let k=as_i64(&row[0]); let(mn,mx)=ref_m[&k];
        assert!(eq(as_f64(&row[1]),mn),"min {k}"); assert!(eq(as_f64(&row[2]),mx),"max {k}");
    }
}
#[test] fn group1_count_sum_avg_combined() {
    let mut db=open_db(); let(ss,_,am)=setup(&mut db,300);
    let ref_m=ref_group(&ss,&am);
    let ref_cnt:BTreeMap<i64,i64>=ss.iter().fold(BTreeMap::new(),|mut m,&k|{*m.entry(k).or_insert(0)+=1;m});
    let r=q(&mut db,"SELECT status,COUNT(*),SUM(amount),AVG(amount) FROM t GROUP BY status");
    for row in &r {
        let k=as_i64(&row[0]);
        assert_eq!(as_i64(&row[1]),*ref_cnt.get(&k).unwrap(),"cnt {k}");
        assert!(eq(as_f64(&row[2]),ref_m[&k].0),"sum {k}");
        assert!(eq(as_f64(&row[3]),ref_m[&k].0/ref_m[&k].1 as f64),"avg {k}");
    }
}
#[test] fn group1_high_cardinality_avg() {
    // GROUP BY id — 200 groups each with 1 row, tests HashMap scaling + AVG
    let mut db=open_db(); let(_,_,am)=setup(&mut db,200);
    let r=q(&mut db,"SELECT id,AVG(amount) FROM t GROUP BY id");
    assert_eq!(r.len(),200);
    for row in &r {
        let id=as_i64(&row[0]) as usize;
        assert!(eq(as_f64(&row[1]),am[id]),"avg id={id}");
    }
}
#[test] fn group1_filtered() {
    let mut db=open_db(); let(ss,ls,am)=setup(&mut db,300);
    let (fs,fa): (Vec<i64>,Vec<f64>)=ss.iter().zip(ls.iter()).zip(am.iter())
        .filter(|((_, l), _)| **l>4).map(|((s, _), a)|(*s, *a)).unzip();
    let ref_m=ref_group(&fs,&fa);
    let r=q(&mut db,"SELECT status,SUM(amount) FROM t WHERE level>4 GROUP BY status");
    for row in &r {
        let k=as_i64(&row[0]); assert!(eq(as_f64(&row[1]),ref_m[&k].0),"filtered {k}");
    }
}
#[test] fn group1_all_same_key() {
    let mut db=open_db();
    db.execute_sql("CREATE TABLE u (k BIGINT, v DOUBLE)").unwrap();
    for i in 0..50i64 { db.execute_sql(&format!("INSERT INTO u(k,v) VALUES(1,{i})")).unwrap(); }
    let r=q(&mut db,"SELECT k,COUNT(*),SUM(v),AVG(v) FROM u GROUP BY k");
    assert_eq!(r.len(),1);
    assert_eq!(as_i64(&r[0][1]),50);
    let s:f64=(0..50i64).map(|x|x as f64).sum();
    eprintln!("r[0]={:?} len={}", r[0], r[0].len());
    assert!(eq(as_f64(&r[0][2]),s),"SUM: got={} want={}",as_f64(&r[0][2]),s);
    assert!(eq(as_f64(&r[0][3]),s/50.0),"AVG: got={} want={}",as_f64(&r[0][3]),s/50.0);
}
#[test] fn group1_negative_keys() {
    let mut db=open_db();
    db.execute_sql("CREATE TABLE u (k BIGINT, v DOUBLE)").unwrap();
    db.execute_sql("INSERT INTO u(k,v) VALUES(-1,10.0),(-1,20.0),(2,5.0)").unwrap();
    let r=q(&mut db,"SELECT k,SUM(v),AVG(v) FROM u GROUP BY k");
    assert_eq!(r.len(),2);
    let by_k: BTreeMap<i64,Vec<Value>>=r.into_iter().map(|row|(as_i64(&row[0]),row)).collect();
    assert!(eq(as_f64(&by_k[&-1][1]),30.0));
    assert!(eq(as_f64(&by_k[&-1][2]),15.0));
    assert!(eq(as_f64(&by_k[&2][1]),5.0));
}

// ══ SECTION 3: Two-column GROUP BY (i128 fast path) ══════════════════════════

#[test] fn group2_count() {
    let mut db=open_db(); let(ss,ls,_)=setup(&mut db,300);
    let mut ref_m:BTreeMap<(i64,i64),i64>=BTreeMap::new();
    for(&s,&l) in ss.iter().zip(ls.iter()) { *ref_m.entry((s,l)).or_insert(0)+=1; }
    let r=q(&mut db,"SELECT status,level,COUNT(*) FROM t GROUP BY status,level");
    assert_eq!(r.len(),ref_m.len(),"group2_count groups");
    for row in &r {
        let k=(as_i64(&row[0]),as_i64(&row[1]));
        assert_eq!(as_i64(&row[2]),*ref_m.get(&k).unwrap(),"cnt {k:?}");
    }
}
#[test] fn group2_sum() {
    let mut db=open_db(); let(ss,ls,am)=setup(&mut db,300);
    let ref_m=ref_group(&ss.iter().zip(ls.iter()).map(|(&s,&l)|(s,l)).collect::<Vec<_>>(),&am);
    let r=q(&mut db,"SELECT status,level,SUM(amount) FROM t GROUP BY status,level");
    for row in &r {
        let k=(as_i64(&row[0]),as_i64(&row[1]));
        assert!(eq(as_f64(&row[2]),ref_m[&k].0),"sum2 {k:?}");
    }
}
#[test] fn group2_avg() {
    let mut db=open_db(); let(ss,ls,am)=setup(&mut db,300);
    let pairs:Vec<(i64,i64)>=ss.iter().zip(ls.iter()).map(|(&s,&l)|(s,l)).collect();
    let ref_m=ref_group(&pairs,&am);
    let r=q(&mut db,"SELECT status,level,AVG(amount) FROM t GROUP BY status,level");
    assert_eq!(r.len(),ref_m.len(),"group2_avg groups");
    for row in &r {
        let k=(as_i64(&row[0]),as_i64(&row[1]));
        let want=ref_m[&k].0/ref_m[&k].1 as f64;
        assert!(eq(as_f64(&row[2]),want),"avg2 {k:?}: got={} want={want}",as_f64(&row[2]));
    }
}
#[test] fn group2_min_max() {
    let mut db=open_db(); let(ss,ls,am)=setup(&mut db,300);
    let pairs:Vec<(i64,i64)>=ss.iter().zip(ls.iter()).map(|(&s,&l)|(s,l)).collect();
    let ref_m=ref_group_minmax(&pairs,&am);
    let r=q(&mut db,"SELECT status,level,MIN(amount),MAX(amount) FROM t GROUP BY status,level");
    for row in &r {
        let k=(as_i64(&row[0]),as_i64(&row[1]));
        assert!(eq(as_f64(&row[2]),ref_m[&k].0),"min2 {k:?}");
        assert!(eq(as_f64(&row[3]),ref_m[&k].1),"max2 {k:?}");
    }
}
#[test] fn group2_count_sum_avg() {
    let mut db=open_db(); let(ss,ls,am)=setup(&mut db,300);
    let pairs:Vec<(i64,i64)>=ss.iter().zip(ls.iter()).map(|(&s,&l)|(s,l)).collect();
    let ref_m=ref_group(&pairs,&am);
    let r=q(&mut db,"SELECT status,level,COUNT(*),SUM(amount),AVG(amount) FROM t GROUP BY status,level");
    for row in &r {
        let k=(as_i64(&row[0]),as_i64(&row[1]));
        assert_eq!(as_i64(&row[2]),ref_m[&k].1,"cnt2 {k:?}");
        assert!(eq(as_f64(&row[3]),ref_m[&k].0),"sum2 {k:?}");
        assert!(eq(as_f64(&row[4]),ref_m[&k].0/ref_m[&k].1 as f64),"avg2 {k:?}");
    }
}
#[test] fn group2_negative_keys() {
    let mut db=open_db();
    db.execute_sql("CREATE TABLE u (a BIGINT, b BIGINT, v DOUBLE)").unwrap();
    let cases:[( i64,i64,f64);4]=[(-2,-3,10.0),(-2,5,20.0),(1,-3,30.0),(1,5,40.0)];
    for (a,b,v) in &cases { db.execute_sql(&format!("INSERT INTO u(a,b,v) VALUES({a},{b},{v})")).unwrap(); }
    let r=q(&mut db,"SELECT a,b,SUM(v),AVG(v) FROM u GROUP BY a,b");
    assert_eq!(r.len(),4);
    for row in &r {
        let a=as_i64(&row[0]); let b=as_i64(&row[1]);
        let exp=cases.iter().find(|(ca,cb,_)|*ca==a&&*cb==b).unwrap().2;
        assert!(eq(as_f64(&row[2]),exp),"neg2 ({a},{b})");
        assert!(eq(as_f64(&row[3]),exp),"avg neg2 ({a},{b})");
    }
}
#[test] fn group2_filtered() {
    let mut db=open_db(); let(ss,ls,am)=setup(&mut db,300);
    let filtered:Vec<((i64,i64),f64)>=ss.iter().zip(ls.iter()).zip(am.iter())
        .filter(|((s,_),_)|**s==0).map(|((s,l),a)|((*s,*l),*a)).collect();
    let fkeys:Vec<(i64,i64)>=filtered.iter().map(|(k,_)|*k).collect();
    let fvals:Vec<f64>=filtered.iter().map(|(_,v)|*v).collect();
    let ref_m=ref_group(&fkeys,&fvals);
    let r=q(&mut db,"SELECT status,level,SUM(amount) FROM t WHERE status=0 GROUP BY status,level");
    for row in &r {
        let k=(as_i64(&row[0]),as_i64(&row[1]));
        assert!(eq(as_f64(&row[2]),ref_m[&k].0),"filtered2 {k:?}");
    }
}
#[test] fn group2_large() {
    // 2000 rows, 30 groups — tests multi-chunk accumulation for 2-col GROUP BY
    let mut db=open_db(); let(ss,ls,am)=setup(&mut db,2000);
    let pairs:Vec<(i64,i64)>=ss.iter().zip(ls.iter()).map(|(&s,&l)|(s,l)).collect();
    let ref_m=ref_group(&pairs,&am);
    let r=q(&mut db,"SELECT status,level,COUNT(*),SUM(amount),AVG(amount) FROM t GROUP BY status,level");
    assert_eq!(r.len(),ref_m.len());
    for row in &r {
        let k=(as_i64(&row[0]),as_i64(&row[1]));
        assert_eq!(as_i64(&row[2]),ref_m[&k].1,"cnt2_large {k:?}");
        assert!(eq(as_f64(&row[3]),ref_m[&k].0),"sum2_large {k:?}");
        assert!(eq(as_f64(&row[4]),ref_m[&k].0/ref_m[&k].1 as f64),"avg2_large {k:?}");
    }
}

// ══ SECTION 4: TopN — all direction combos ════════════════════════════════════

#[test] fn topn_asc() {
    let mut db=open_db(); let(_,_,am)=setup(&mut db,200);
    let r=q(&mut db,"SELECT amount FROM t ORDER BY amount ASC LIMIT 5");
    let mut s=am.clone(); s.sort_by(|a,b|a.partial_cmp(b).unwrap());
    for(i,row) in r.iter().enumerate() { assert!(eq(as_f64(&row[0]),s[i]),"topn_asc[{i}]"); }
}
#[test] fn topn_desc() {
    let mut db=open_db(); let(_,_,am)=setup(&mut db,200);
    let r=q(&mut db,"SELECT amount FROM t ORDER BY amount DESC LIMIT 5");
    let mut s=am.clone(); s.sort_by(|a,b|b.partial_cmp(a).unwrap());
    for(i,row) in r.iter().enumerate() { assert!(eq(as_f64(&row[0]),s[i]),"topn_desc[{i}]"); }
}
#[test] fn topn_offset() {
    let mut db=open_db(); let(_,_,am)=setup(&mut db,200);
    let r=q(&mut db,"SELECT amount FROM t ORDER BY amount ASC LIMIT 5 OFFSET 10");
    let mut s=am.clone(); s.sort_by(|a,b|a.partial_cmp(b).unwrap());
    for(i,row) in r.iter().enumerate() { assert!(eq(as_f64(&row[0]),s[10+i]),"topn_offset[{i}]"); }
}
#[test] fn topn_2key_asc_asc() {
    let mut db=open_db(); let(ss,ls,_)=setup(&mut db,200);
    let r=q(&mut db,"SELECT status,level FROM t ORDER BY status ASC,level ASC LIMIT 20");
    // Reference: sort all by (status ASC, level ASC), take top 20
    let mut all:Vec<(i64,i64)>=ss.iter().zip(ls.iter()).map(|(&s,&l)|(s,l)).collect();
    all.sort_by(|a,b|a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
    for(i,row) in r.iter().enumerate() {
        assert_eq!((as_i64(&row[0]),as_i64(&row[1])),all[i],"2k_asc_asc[{i}]");
    }
}
#[test] fn topn_2key_asc_desc() {
    let mut db=open_db(); let(ss,ls,_)=setup(&mut db,200);
    let r=q(&mut db,"SELECT status,level FROM t ORDER BY status ASC,level DESC LIMIT 20");
    let mut all:Vec<(i64,i64)>=ss.iter().zip(ls.iter()).map(|(&s,&l)|(s,l)).collect();
    all.sort_by(|a,b|a.0.cmp(&b.0).then(b.1.cmp(&a.1)));
    for(i,row) in r.iter().enumerate() {
        assert_eq!((as_i64(&row[0]),as_i64(&row[1])),all[i],"2k_asc_desc[{i}]");
    }
}
#[test] fn topn_2key_desc_asc() {
    let mut db=open_db(); let(ss,ls,_)=setup(&mut db,200);
    let r=q(&mut db,"SELECT status,level FROM t ORDER BY status DESC,level ASC LIMIT 20");
    let mut all:Vec<(i64,i64)>=ss.iter().zip(ls.iter()).map(|(&s,&l)|(s,l)).collect();
    all.sort_by(|a,b|b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
    for(i,row) in r.iter().enumerate() {
        assert_eq!((as_i64(&row[0]),as_i64(&row[1])),all[i],"2k_desc_asc[{i}]");
    }
}
#[test] fn topn_2key_desc_desc() {
    let mut db=open_db(); let(ss,ls,_)=setup(&mut db,200);
    let r=q(&mut db,"SELECT status,level FROM t ORDER BY status DESC,level DESC LIMIT 20");
    let mut all:Vec<(i64,i64)>=ss.iter().zip(ls.iter()).map(|(&s,&l)|(s,l)).collect();
    all.sort_by(|a,b|b.0.cmp(&a.0).then(b.1.cmp(&a.1)));
    for(i,row) in r.iter().enumerate() {
        assert_eq!((as_i64(&row[0]),as_i64(&row[1])),all[i],"2k_desc_desc[{i}]");
    }
}
#[test] fn topn_limit_bigger_than_n() {
    let mut db=open_db(); let(_,_,am)=setup(&mut db,10);
    let r=q(&mut db,"SELECT amount FROM t ORDER BY amount ASC LIMIT 10000");
    assert_eq!(r.len(),10);
    let mut s=am.clone(); s.sort_by(|a,b|a.partial_cmp(b).unwrap());
    for(i,row) in r.iter().enumerate() { assert!(eq(as_f64(&row[0]),s[i])); }
}
#[test] fn topn_k_equals_one() {
    let mut db=open_db(); let(_,_,am)=setup(&mut db,100);
    let r=q(&mut db,"SELECT amount FROM t ORDER BY amount DESC LIMIT 1");
    let max=am.iter().cloned().fold(f64::NEG_INFINITY,f64::max);
    assert_eq!(r.len(),1); assert!(eq(as_f64(&r[0][0]),max));
}
#[test] fn topn_2key_large() {
    // 1000 rows, verify 2-key sort correctness at scale
    let mut db=open_db(); let(ss,ls,_)=setup(&mut db,1000);
    let r=q(&mut db,"SELECT status,level FROM t ORDER BY status ASC,level DESC LIMIT 50");
    let mut all:Vec<(i64,i64)>=ss.iter().zip(ls.iter()).map(|(&s,&l)|(s,l)).collect();
    all.sort_by(|a,b|a.0.cmp(&b.0).then(b.1.cmp(&a.1)));
    for(i,row) in r.iter().enumerate() {
        assert_eq!((as_i64(&row[0]),as_i64(&row[1])),all[i],"2k_large[{i}]");
    }
}

// ══ SECTION 5: GROUP+ORDER+LIMIT combined ════════════════════════════════════

#[test] fn group_order_limit_top2_sum_desc() {
    let mut db=open_db(); let(ss,_,am)=setup(&mut db,300);
    let ref_m=ref_group(&ss,&am);
    let r=q(&mut db,"SELECT status,SUM(amount) AS s FROM t GROUP BY status ORDER BY s DESC LIMIT 2");
    assert_eq!(r.len(),2);
    let mut ref_vec:Vec<(i64,f64)>=ref_m.iter().map(|(&k,(s,_))|(k,*s)).collect();
    ref_vec.sort_by(|a,b|b.1.partial_cmp(&a.1).unwrap());
    for(i,row) in r.iter().enumerate() {
        assert!(eq(as_f64(&row[1]),ref_vec[i].1),"grp_ord_lim[{i}]");
    }
}
#[test] fn group_order_limit_count_asc() {
    let mut db=open_db(); let(ss,_,_)=setup(&mut db,300);
    let ref_cnt:BTreeMap<i64,i64>=ss.iter().fold(BTreeMap::new(),|mut m,&k|{*m.entry(k).or_insert(0)+=1;m});
    let r=q(&mut db,"SELECT status,COUNT(*) AS c FROM t GROUP BY status ORDER BY c ASC LIMIT 2");
    let mut ref_vec:Vec<(i64,i64)>=ref_cnt.into_iter().collect();
    ref_vec.sort_by_key(|x|x.1);
    for(i,row) in r.iter().enumerate() {
        assert_eq!(as_i64(&row[1]),ref_vec[i].1,"grp_cnt_asc[{i}]");
    }
}
#[test] fn group_order_limit_with_filter() {
    let mut db=open_db(); let(ss,ls,am)=setup(&mut db,300);
    let (fs,fa):(Vec<i64>,Vec<f64>)=ss.iter().zip(ls.iter()).zip(am.iter())
        .filter(|((_,l),_)|**l>4).map(|((s,_),a)|(*s,*a)).unzip();
    let ref_m=ref_group(&fs,&fa);
    let r=q(&mut db,"SELECT status,SUM(amount) AS s FROM t WHERE level>4 GROUP BY status ORDER BY s DESC LIMIT 3");
    let mut ref_vec:Vec<(i64,f64)>=ref_m.iter().map(|(&k,(s,_))|(k,*s)).collect();
    ref_vec.sort_by(|a,b|b.1.partial_cmp(&a.1).unwrap());
    for(i,row) in r.iter().enumerate() {
        assert!(eq(as_f64(&row[1]),ref_vec[i].1),"grp_ord_filter[{i}]");
    }
}

// ══ SECTION 6: Edge cases ═════════════════════════════════════════════════════

#[test] fn empty_table_all_ops() {
    let mut db=open_db();
    db.execute_sql("CREATE TABLE u (k BIGINT, v DOUBLE)").unwrap();
    assert_eq!(scalar_i64(&mut db,"SELECT COUNT(*) FROM u"),0);
    let r=q(&mut db,"SELECT k,SUM(v) FROM u GROUP BY k");
    assert_eq!(r.len(),0);
    let r2=q(&mut db,"SELECT v FROM u ORDER BY v DESC LIMIT 5");
    assert_eq!(r2.len(),0);
}
#[test] fn single_row() {
    let mut db=open_db();
    db.execute_sql("CREATE TABLE u (k BIGINT, v DOUBLE)").unwrap();
    db.execute_sql("INSERT INTO u(k,v) VALUES(7,3.14)").unwrap();
    assert_eq!(scalar_i64(&mut db,"SELECT COUNT(*) FROM u"),1);
    assert!(eq(scalar_f64(&mut db,"SELECT AVG(v) FROM u"),3.14));
    let r=q(&mut db,"SELECT k,AVG(v) FROM u GROUP BY k");
    assert_eq!(r.len(),1); assert!(eq(as_f64(&r[0][1]),3.14));
    let r2=q(&mut db,"SELECT v FROM u ORDER BY v ASC LIMIT 10");
    assert_eq!(r2.len(),1); assert!(eq(as_f64(&r2[0][0]),3.14));
}
#[test] fn cache_invalidation_after_insert() {
    let mut db=open_db(); setup(&mut db,100);
    let cnt1=scalar_i64(&mut db,"SELECT COUNT(*) FROM t");
    db.execute_sql("INSERT INTO t(id,status,level,amount) VALUES(999,0,0,99.9)").unwrap();
    let cnt2=scalar_i64(&mut db,"SELECT COUNT(*) FROM t");
    assert_eq!(cnt2,cnt1+1,"cache must invalidate after INSERT");
}
#[test] fn cache_invalidation_after_delete() {
    let mut db=open_db(); setup(&mut db,100);
    let s1=scalar_f64(&mut db,"SELECT SUM(amount) FROM t");
    db.execute_sql("DELETE FROM t WHERE id=0").unwrap();
    let s2=scalar_f64(&mut db,"SELECT SUM(amount) FROM t");
    assert!(s2<s1,"sum must decrease after DELETE");
}
#[test] fn multi_chunk_correctness() {
    // 5000 rows → multiple 2048-row chunks — verify aggregation across chunk boundaries
    let mut db=open_db(); let(_,_,am)=setup(&mut db,5000);
    let want_sum:f64=am.iter().sum();
    let want_avg=want_sum/5000.0;
    assert!(eq(scalar_f64(&mut db,"SELECT SUM(amount) FROM t"),want_sum),"5k sum");
    assert!(eq(scalar_f64(&mut db,"SELECT AVG(amount) FROM t"),want_avg),"5k avg");
    assert_eq!(scalar_i64(&mut db,"SELECT COUNT(*) FROM t"),5000,"5k count");
}
