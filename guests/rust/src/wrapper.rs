//! Wrapper for [DataFusion] types so that the implement the respective [WIT interfaces](crate::bindings).
//!
//!
//! [DataFusion]: https://datafusion.apache.org/
use std::sync::Arc;

use crate::bindings::exports::datafusion_udf_wasm::udf::types as wit_types;
use arrow::datatypes::{DataType, Field, Metadata};
use datafusion_common::config::ConfigOptions;
use datafusion_expr::ScalarUDFImpl;

/// Wraps [`Field`] so that it implements the [WIT definition]
///
///
/// [WIT definition]: wit_types::GuestScalarUdf
#[derive(Debug)]
pub struct FieldWrapper(Arc<Field>);

impl FieldWrapper {
    /// Get wrapped [`Field`].
    pub fn inner(&self) -> &Arc<Field> {
        &self.0
    }
}

impl wit_types::GuestField for FieldWrapper {
    fn new(args: wit_types::FieldArgs) -> Result<wit_types::Field, wit_types::DataFusionError> {
        let wit_types::FieldArgs {
            name,
            data_type,
            nullable,
            dict_is_ordered,
            metadata,
        } = args;

        let field = Arc::new(
            Field::new(name, data_type.try_into()?, nullable)
                .with_dict_is_ordered(dict_is_ordered)
                .with_metadata(metadata.into_iter().collect::<Metadata>()),
        );
        Ok(wit_types::Field::new(Self(field)))
    }
}

/// Wraps [`ConfigOptions`] so that it implements the [WIT definition].
///
///
/// [WIT definition]: wit_types::GuestScalarUdf
#[derive(Debug)]
pub struct ConfigOptionsWrapper(Arc<ConfigOptions>);

impl ConfigOptionsWrapper {
    /// Get wrapped [`ConfigOptions`].
    pub fn inner(&self) -> &Arc<ConfigOptions> {
        &self.0
    }
}

impl wit_types::GuestConfigOptions for ConfigOptionsWrapper {
    fn from_string_hash_map(
        settings: Vec<(String, String)>,
    ) -> Result<wit_types::ConfigOptions, wit_types::DataFusionError> {
        let config_options = Arc::new(ConfigOptions::from_string_hash_map(
            &settings.into_iter().collect(),
        )?);
        Ok(wit_types::ConfigOptions::new(Self(config_options)))
    }
}

/// Wraps a [`ScalarUDFImpl`] so that it implements the [WIT definition].
///
///
/// [WIT definition]: wit_types::GuestScalarUdf
#[derive(Debug)]
pub struct ScalarUdfWrapper(Arc<dyn ScalarUDFImpl>);

impl ScalarUdfWrapper {
    /// Create new wrapper from [`ScalarUDFImpl`].
    pub fn new(udf: Arc<dyn ScalarUDFImpl>) -> Self {
        Self(udf)
    }
}

impl wit_types::GuestScalarUdf for ScalarUdfWrapper {
    fn name(&self) -> String {
        self.0.name().to_owned()
    }

    fn signature(&self) -> wit_types::Signature {
        self.0
            .signature()
            .clone()
            .try_into()
            .expect("signature conversion")
    }

    fn return_type(
        &self,
        arg_types: Vec<wit_types::DataType>,
    ) -> Result<wit_types::DataType, wit_types::DataFusionError> {
        let arg_types = arg_types
            .into_iter()
            .map(DataType::try_from)
            .collect::<Result<Vec<_>, _>>()?;
        let data_type = self.0.return_type(&arg_types)?;
        Ok(data_type.into())
    }

    fn invoke_with_args(
        &self,
        args: wit_types::ScalarFunctionArgs<'_>,
    ) -> Result<wit_types::ColumnarValue, wit_types::DataFusionError> {
        let args = args.try_into()?;
        let cval = self.0.invoke_with_args(args)?;
        let cval = cval.try_into()?;
        Ok(cval)
    }
}
