#[cfg(test)]
mod tests {
    use crate::discover::get_type;
    use crate::discover::ManifoldDataType;
    use serde_json::Value;

    #[test]
    fn test_get_type_int() {
        let subject = 123;
        assert_ne!(get_type(&mut subject.to_string()), ManifoldDataType::Double);
    }

    #[test]
    fn test_get_bool_true() {
        let subject = true;
        assert_ne!(get_type(&mut subject.to_string()), ManifoldDataType::Double);
    }

    #[test]
    fn test_get_type_bool_false() {
        let subject = false;
        assert_ne!(get_type(&mut subject.to_string()), ManifoldDataType::Double);
    }

    #[test]
    fn test_get_type_bool_true_1() {
        let subject = 1;
        assert_ne!(get_type(&mut subject.to_string()), ManifoldDataType::Double);
    }

    #[test]
    fn test_get_type_bool_false_0() {
        let subject = 0;
        assert_ne!(get_type(&mut subject.to_string()), ManifoldDataType::Double);
    }

    #[test]
    fn test_get_type_string() {
        let subject = "sd";
        assert_ne!(get_type(&mut subject.to_string()), ManifoldDataType::Double);
    }

    #[test]
    fn test_get_type_float_1() {
        let subject = 1.2;
        assert_eq!(
            get_type(&mut subject.to_string()),
            ManifoldDataType::Decimal
        );
    }

    #[test]
    fn test_get_type_float_2() {
        let subject = 0.2;
        assert_eq!(
            get_type(&mut subject.to_string()),
            ManifoldDataType::Decimal
        );
    }

    #[test]
    fn test_get_type_float_4() {
        let subject = "0.0";
        assert_eq!(
            get_type(&mut subject.to_string()),
            ManifoldDataType::Decimal
        );
    }

    #[test]
    fn test_get_type_float_4_2() {
        let subject = "23.4";
        let json_value: Value = serde_json::from_str(subject).unwrap();
        let value: &mut String = &mut json_value.to_string();
        assert_eq!(get_type(value), ManifoldDataType::Decimal);
    }

    #[test]
    fn test_get_type_float_5() {
        let subject = "-0.1";
        assert_eq!(
            get_type(&mut subject.to_string()),
            ManifoldDataType::Decimal
        );
    }

    #[test]
    fn test_get_type_float_6() {
        let subject = "+0.1";
        assert_eq!(
            get_type(&mut subject.to_string()),
            ManifoldDataType::Decimal
        );
    }

    #[test]
    fn test_get_type_money_string_decimal() {
        assert_eq!(
            get_type(&mut "\"50.00\"".to_string()),
            ManifoldDataType::Decimal
        );
        assert_eq!(
            get_type(&mut "\"120.50\"".to_string()),
            ManifoldDataType::Decimal
        );
    }

    #[test]
    fn test_get_type_scientific_stays_double() {
        let subject = "1e3";
        assert_eq!(get_type(&mut subject.to_string()), ManifoldDataType::Double);
    }

    #[test]
    fn test_get_type_version_like_not_decimal() {
        assert_eq!(
            get_type(&mut "\"1.0.0\"".to_string()),
            ManifoldDataType::String
        );
    }
}
