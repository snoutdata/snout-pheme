use super::*;

fn checked(tables: usize, asked: usize, problems: &[&str]) -> Checked {
	Checked {
		database: "shop".into(),
		tables,
		asked,
		added: Vec::new(),
		found: Found {
			problems: problems.iter().map(|p| p.to_string()).collect(),
			notes: vec!["t.c: a note".into()],
		},
	}
}

#[test]
fn only_a_look_at_every_table_passes() {
	assert!(checked(2, 2, &[]).passed());
	assert!(!checked(0, 0, &[]).passed());
	assert!(!checked(0, 2, &[]).passed());
	assert!(!checked(1, 2, &[]).passed());
	assert!(!checked(2, 2, &["t: wrong"]).passed());
}

#[test]
fn the_list_says_what_was_looked_at() {
	let text = checked(2, 2, &["t.a: one", "t.b: two"]).text();
	assert!(text.starts_with("PROBLEM   t.a: one\nPROBLEM   t.b: two\nMAY STOP  t.c: a note\n"));
	assert!(text.contains("Looked at 2 of 2 tables of shop: 2 problems, 1 things that may stop it later. The copy would stop."));
	assert!(checked(0, 0, &[]).text().contains("No table was looked at"));
	assert!(!text.contains("ADDED"));
	let more = |problems: &[&str]| Checked {
		added: vec!["b".into(), "c".into()],
		..checked(3, 3, problems)
	};
	assert!(
		more(&["c: wrong"])
			.text()
			.contains(" As it is, not all of it would be copied.")
	);
	assert!(
		more(&[])
			.text()
			.contains("\nADDED     b, c: copied beside the tables that run already, which go on\n")
	);
}
