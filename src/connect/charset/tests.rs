use super::*;

/// As MySQL 8.0.46 answered `convert(_latin1 x'…' using utf8mb4)`.
#[test]
fn latin1_as_mysql_converts_it() {
	let hex = |bytes: &[u8]| hex::encode_upper(latin1_to_utf8(bytes.to_vec()));
	assert_eq!(hex(b"\x81\x8D\x8F\x90\x9D"), "C281C28DC28FC290C29D");
	assert_eq!(
		hex(b"\x80\x82\x83\x84\x85\x86\x87\x88\x89"),
		"E282ACE2809AC692E2809EE280A6E280A0E280A1CB86E280B0"
	);
	assert_eq!(
		latin1_to_utf8(b"Jos\xE9 \x80".to_vec()),
		"José €".as_bytes()
	);
	assert_eq!(latin1_to_utf8(b"plain".to_vec()), b"plain");
}

/// Each of the 256 bytes is one character, and no two are the same one.
#[test]
fn no_two_bytes_are_one_character() {
	let all = String::from_utf8(latin1_to_utf8((0..=255).collect())).expect("UTF-8");
	let distinct: std::collections::BTreeSet<char> = all.chars().collect();
	assert_eq!((all.chars().count(), distinct.len()), (256, 256));
}

/// The numbers MySQL 8.0.46 wrote: 8 for a latin1 column, 255 for a utf8mb4 one.
#[test]
fn collations_by_number() {
	assert_eq!(of_collation(8), Charset::Latin1);
	assert_eq!(of_collation(47), Charset::Latin1);
	for utf8 in [11, 33, 45, 46, 63, 83, 224, 255, 309, 2304] {
		assert_eq!(of_collation(utf8), Charset::Utf8, "{utf8}");
	}
	// cp1251, gbk, latin2, utf16.
	for other in [51, 28, 9, 54, 248] {
		assert_eq!(of_collation(other), Charset::Other, "{other}");
	}
	assert_eq!(of_collation(0), Charset::Unsaid);
	// MariaDB's own, as 10.6.28 and 11.4.14 number them: nopad ones are the ordinary number and 1024.
	for latin1 in [1032, 1071] {
		assert_eq!(of_collation(latin1), Charset::Latin1, "{latin1}");
	}
	for utf8 in [
		576, 577, 578, 608, 609, 610, 1035, 1057, 1069, 1070, 1089, 1107, 1216, 1238, 1248, 1270,
		2048, 2247, 2503,
	] {
		assert_eq!(of_collation(utf8), Charset::Utf8, "{utf8}");
	}
	// big5, latin2, ucs2 and utf32 with nopad; ucs2, utf16 and utf32 of uca1400.
	for other in [1025, 1033, 1059, 1084, 2560, 2816, 3271] {
		assert_eq!(of_collation(other), Charset::Other, "{other}");
	}
}
