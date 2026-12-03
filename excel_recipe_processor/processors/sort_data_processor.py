"""
Sort data step processor for Excel automation recipes.

excel_recipe_processor/processors/sort_data_processor.py

Handles sorting DataFrame rows by one or multiple columns with flexible options.
"""

import pandas as pd
import logging

from typing import Any

from excel_recipe_processor.core.base_processor import StepProcessorError, TransformBaseProcessor
from excel_recipe_processor.core.config_schema import Key, Schema, name_list


logger = logging.getLogger(__name__)


class SortDataProcessor(TransformBaseProcessor):
    """
    Processor for sorting DataFrame rows by specified columns.
    
    Supports single and multi-column sorting with ascending/descending options,
    custom sort orders, and null value handling.
    """
    
    @classmethod
    def config_schema(cls) -> Schema:
        """Declared keys (2026-09-03); see core/config_schema.py."""
        return Schema([
            name_list('columns', required=True),
            Key('sort_type', 'str', required=True, choices=['ascending', 'descending', 'custom']),
            Key('custom_orders', 'open_mapping', description='column -> ordered value list, for sort_type custom'),
            Key('case_sensitive', 'bool', default=False, description='Excel default: case-insensitive'),
            Key('na_position', 'str', default='last', choices=['first', 'last']),
            Key('empty_input_policy', 'str', default='error', choices=['error', 'pass_through'],
                description="An input stage with no rows: 'error' stops the recipe (default - an empty main "
                            "table is usually a failed import upstream); 'pass_through' hands the empty frame "
                            "on, columns intact - for a stage that is legitimately empty on some runs, such "
                            "as a report of exceptions when there are none"),
        ])

    @classmethod
    def get_minimal_config(cls) -> dict:
        """Updated minimal config for new API."""
        return {
            'columns': ['test_column'],
            'sort_type': 'ascending'
        }
    
    def execute(self, data: Any) -> pd.DataFrame:
        """
        Execute the sorting operation on the provided DataFrame.
        
        Args:
            data: Input pandas DataFrame to sort
            
        Returns:
            Sorted pandas DataFrame
            
        Raises:
            StepProcessorError: If sorting fails
        """
        self.log_step_start()
        
        # Guard clause: ensure we have a DataFrame
        if not isinstance(data, pd.DataFrame):
            raise StepProcessorError(f"Sort data step '{self.step_name}' requires a pandas DataFrame")
        
        # OPT empty_input_policy (2026-12-03): see add_calculated_column;
        # nothing to sort is not a failure for a stage allowed to be empty.
        empty_input_policy = self.get_config_value('empty_input_policy', 'error')
        if empty_input_policy not in ('error', 'pass_through'):
            raise StepProcessorError(
                f"Sort data step '{self.step_name}': invalid empty_input_policy "
                f"'{empty_input_policy}'. Supported: error (default), pass_through"
            )
        if len(data) == 0 and len(data.columns) > 0 and empty_input_policy == 'pass_through':
            logger.info(f"'{self.step_name}': input has 0 rows; nothing to sort, passing the empty frame through")
            self.log_step_complete("0 rows in, 0 rows out")
            return data.copy()

        self.validate_data_not_empty(data)
        
        # Validate required configuration
        self.validate_required_fields(['columns', 'sort_type'])
        
        columns = self.get_config_value('columns')
        sort_type = self.get_config_value('sort_type')
        custom_orders = self.get_config_value('custom_orders', {})
        na_position = self.get_config_value('na_position', 'last')
        # One key, one polarity, everywhere (2026-09-03 rulebook): Excel
        # compares case-insensitively by default, so does this
        ignore_case = not self.get_config_value('case_sensitive', False)
        
        # Validate configuration
        self._validate_sort_config(data, columns, sort_type, custom_orders, na_position)
        
        # Work on a copy
        result_data = data.copy()
        
        try:
            # Apply sorting based on sort_type
            if sort_type == "custom":
                if not custom_orders:
                    raise StepProcessorError(f"sort_type 'custom' requires custom_orders to be specified")
                result_data = self._apply_custom_sort(result_data, columns, custom_orders, na_position)
            elif sort_type in ["ascending", "descending"]:
                ascending = (sort_type == "ascending")
                result_data = self._apply_standard_sort(result_data, columns, ascending, na_position, ignore_case)
            else:
                raise StepProcessorError(f"Invalid sort_type '{sort_type}'. Must be 'ascending', 'descending', or 'custom'")
            
            result_info = f"sorted by {len(columns) if isinstance(columns, list) else 1} column(s) using {sort_type} order"
            self.log_step_complete(result_info)
            
            return result_data
            
        except Exception as e:
            if isinstance(e, StepProcessorError):
                raise
            else:
                raise StepProcessorError(f"Error sorting data in step '{self.step_name}': {e}")
    
    def _validate_sort_config(self, df: pd.DataFrame, columns, sort_type, custom_orders, na_position) -> None:
        """
        Validate sorting configuration parameters.
        
        Args:
            df: Input DataFrame
            columns: Column(s) to sort by
            sort_type: Type of sorting to apply
            custom_orders: Custom sort orders (when sort_type is 'custom')
            na_position: Position for null values
        """
        # Validate columns
        if isinstance(columns, str):
            columns = [columns]
        
        if not isinstance(columns, list):
            raise StepProcessorError("'columns' must be a string or list of strings")
        
        if len(columns) == 0:
            raise StepProcessorError("'columns' list cannot be empty")
        
        for col in columns:
            if not isinstance(col, str):
                raise StepProcessorError(f"Column name must be a string, got: {type(col)}")
            if col not in df.columns:
                available_columns = list(df.columns)
                raise StepProcessorError(
                    f"Sort column '{col}' not found. "
                    f"Available columns: {available_columns}"
                )
        
        # Validate sort_type
        valid_sort_types = ['ascending', 'descending', 'custom']
        if sort_type not in valid_sort_types:
            raise StepProcessorError(f"'sort_type' must be one of: {valid_sort_types}")
        
        # Validate custom_orders when sort_type is custom
        if sort_type == 'custom':
            if not isinstance(custom_orders, dict):
                raise StepProcessorError("'custom_orders' must be a dictionary when sort_type is 'custom'")
            
            if not custom_orders:
                raise StepProcessorError("'custom_orders' cannot be empty when sort_type is 'custom'")
            
            for col, order in custom_orders.items():
                if col not in columns:
                    raise StepProcessorError(f"Custom order specified for column '{col}' which is not in sort columns")
                if not isinstance(order, list):
                    raise StepProcessorError(f"Custom order for column '{col}' must be a list")
                if len(order) == 0:
                    raise StepProcessorError(f"Custom order for column '{col}' cannot be empty")
        
        # Validate na_position
        if na_position not in ['first', 'last']:
            raise StepProcessorError("'na_position' must be 'first' or 'last'")
    
    def _apply_standard_sort(self, df: pd.DataFrame, columns, ascending: bool, na_position, ignore_case) -> pd.DataFrame:
        """
        Apply standard pandas sorting.
        
        Args:
            df: DataFrame to sort
            columns: Column(s) to sort by
            ascending: Sort direction (True for ascending, False for descending)
            na_position: Position for null values
            ignore_case: Whether to ignore case for string sorting
            
        Returns:
            Sorted DataFrame
        """
        # Handle case-insensitive sorting for string columns
        if ignore_case:
            sort_data = df.copy()
            temp_columns = []
            
            for col in columns:
                # pandas 3: string columns report dtype 'str', not 'object';
                # is_string_dtype covers both, so case-folding is not
                # silently skipped on every string column.
                if pd.api.types.is_string_dtype(df[col]):
                    temp_col = f"{col}_sort_temp"
                    # map() preserves NA and non-string values, so
                    # na_position semantics survive the case fold
                    # (astype(str) turned None into a sortable string)
                    sort_data[temp_col] = df[col].map(
                        lambda v: v.lower() if isinstance(v, str) else v)
                    temp_columns.append(temp_col)
                else:
                    temp_columns.append(col)
            
            # Sort by temporary columns
            sorted_data = sort_data.sort_values(
                by=temp_columns,
                ascending=ascending,
                na_position=na_position
            )
            
            # Remove temporary columns and return
            result = df.loc[sorted_data.index].copy()
            
        else:
            # Standard sorting
            result = df.sort_values(
                by=columns,
                ascending=ascending,
                na_position=na_position
            )
        
        logger.debug(f"Applied standard sort: columns={columns}, ascending={ascending}")
        return result
    
    def _apply_custom_sort(self, df: pd.DataFrame, columns, custom_orders, na_position) -> pd.DataFrame:
        """
        Apply custom sorting with specified value orders.
        
        Args:
            df: DataFrame to sort
            columns: Column(s) to sort by
            custom_orders: Custom sort orders for specified columns
            na_position: Position for null values
            
        Returns:
            Sorted DataFrame
        """
        sort_data = df.copy()
        
        # Create categorical columns with custom orders
        for col in columns:
            if col in custom_orders:
                custom_order = custom_orders[col]
                
                # Create categorical with specified order
                sort_data[col] = pd.Categorical(
                    df[col], 
                    categories=custom_order, 
                    ordered=True
                )
                
                logger.debug(f"Applied custom order to column '{col}': {custom_order}")
        
        # Sort using the categorical columns
        result = sort_data.sort_values(
            by=columns,
            ascending=True,  # Custom orders always use ascending sort of the categorical
            na_position=na_position
        )
        
        # Return original data in the new order
        return df.loc[result.index].copy()
    
    def sort_by_frequency(self, df: pd.DataFrame, column: str, ascending: bool = False) -> pd.DataFrame:
        """
        Sort DataFrame by value frequency in a column.
        
        Args:
            df: DataFrame to sort
            column: Column to base frequency sorting on
            ascending: Whether to sort by frequency ascending (least frequent first)
            
        Returns:
            DataFrame sorted by value frequency
        """
        if column not in df.columns:
            raise StepProcessorError(f"Column '{column}' not found for frequency sorting")
        
        # Get value counts and create frequency mapping
        freq_map = df[column].value_counts(ascending=ascending).to_dict()
        
        # Add frequency column for sorting
        df_with_freq = df.copy()
        df_with_freq['_freq_sort'] = df[column].map(freq_map)
        
        # Sort by frequency, then by original values for ties
        result = df_with_freq.sort_values(
            by=['_freq_sort', column], 
            ascending=[ascending, True]
        )
        
        # Remove temporary frequency column
        return result.drop(columns=['_freq_sort'])
    
    def sort_by_custom_function(self, df: pd.DataFrame, column: str, sort_key_func) -> pd.DataFrame:
        """
        Sort DataFrame using a custom function to generate sort keys.
        
        Args:
            df: DataFrame to sort
            column: Column to apply custom sorting to
            sort_key_func: Function that takes a value and returns a sort key
            
        Returns:
            Sorted DataFrame
        """
        if column not in df.columns:
            raise StepProcessorError(f"Column '{column}' not found for custom function sorting")
        
        try:
            # Create temporary sort key column
            df_with_key = df.copy()
            df_with_key['_custom_sort_key'] = df[column].apply(sort_key_func)
            
            # Sort by the custom keys
            result = df_with_key.sort_values(by='_custom_sort_key')
            
            # Remove temporary key column
            return result.drop(columns=['_custom_sort_key'])
            
        except Exception as e:
            raise StepProcessorError(f"Error applying custom sort function: {e}")
    
    def sort_by_multiple_criteria(self, df: pd.DataFrame, criteria: list) -> pd.DataFrame:
        """
        Sort DataFrame by multiple criteria with different options per column.
        
        Args:
            df: DataFrame to sort
            criteria: List of dictionaries, each specifying column and options
            
        Returns:
            Sorted DataFrame
        """
        if not isinstance(criteria, list) or len(criteria) == 0:
            raise StepProcessorError("Criteria must be a non-empty list")
        
        sort_data = df.copy()
        sort_columns = []
        sort_ascending = []
        
        # Process each criterion
        for i, criterion in enumerate(criteria):
            if not isinstance(criterion, dict):
                raise StepProcessorError(f"Criterion {i+1} must be a dictionary")
            
            if 'column' not in criterion:
                raise StepProcessorError(f"Criterion {i+1} must have 'column' field")
            
            col = criterion['column']
            ascending = criterion.get('ascending', True)
            custom_order = criterion.get('custom_order', None)
            # Changed to 'True' to align with default case_sensitive=False in other processors
            ignore_case = not criterion.get('case_sensitive', False)
            
            if col not in df.columns:
                raise StepProcessorError(f"Column '{col}' not found in criterion {i+1}")
            
            # Apply transformations for this criterion
            if custom_order:
                sort_data[col] = pd.Categorical(df[col], categories=custom_order, ordered=True)
            elif ignore_case and pd.api.types.is_string_dtype(df[col]):
                # pandas 3: string dtype is 'str', not 'object'; and the
                # fold must preserve NA (astype(str) made None sortable)
                temp_col = f"{col}_case_insensitive"
                sort_data[temp_col] = df[col].map(
                    lambda v: v.lower() if isinstance(v, str) else v)
                col = temp_col
            
            sort_columns.append(col)
            sort_ascending.append(ascending)
        
        # Apply the sort
        result = sort_data.sort_values(by=sort_columns, ascending=sort_ascending)
        
        # Return original data in new order
        return df.loc[result.index].copy()
    
    def get_sort_analysis(self, df: pd.DataFrame, column: str) -> dict:
        """
        Analyze a column for sorting characteristics.
        
        Args:
            df: DataFrame to analyze
            column: Column to analyze
            
        Returns:
            Dictionary with sorting analysis
        """
        if column not in df.columns:
            raise StepProcessorError(f"Column '{column}' not found for analysis")
        
        series = df[column]
        
        analysis = {
            'column_name': column,
            'data_type': str(series.dtype),
            'total_values': len(series),
            'unique_values': series.nunique(),
            'null_count': series.isnull().sum(),
            'is_already_sorted': series.is_monotonic_increasing,
            'is_reverse_sorted': series.is_monotonic_decreasing
        }
        
        # Add type-specific analysis
        if pd.api.types.is_numeric_dtype(series):
            analysis.update({
                'min_value': series.min(),
                'max_value': series.max(),
                'mean_value': series.mean()
            })
        elif pd.api.types.is_string_dtype(series) or series.dtype == 'object':
            analysis.update({
                'avg_length': series.astype(str).str.len().mean(),
                'most_common': series.value_counts().head(5).to_dict()
            })
        elif pd.api.types.is_datetime64_any_dtype(series):
            analysis.update({
                'earliest_date': series.min(),
                'latest_date': series.max()
            })
        
        return analysis
    
    def get_capabilities(self) -> dict:
        """
        Get processor capabilities information.
        
        Returns:
            Dictionary with processor capabilities
        """
        return {
            'description': 'Sort DataFrame rows by one or multiple columns',
            'supported_options': [
                'single_column_sort', 'multi_column_sort', 'custom_sort_orders',
                'case_insensitive_sort', 'null_position_control', 'frequency_based_sort'
            ],
            'na_positions': ['first', 'last'],
            'sort_directions': ['ascending', 'descending'],
            'special_methods': [
                'sort_by_frequency', 'sort_by_custom_function', 'sort_by_multiple_criteria'
            ]
        }
    
    def get_usage_examples(self) -> dict:
        """Get complete usage examples for the sort_data processor."""
        from excel_recipe_processor.utils.processor_examples_loader import load_processor_examples
        return load_processor_examples('sort_data')

# End of file #
