"""
Base step processor for Excel automation recipes.

Defines the interface and common functionality that all step processors must implement.
"""

import time
import logging

import pandas as pd

from abc import ABC, abstractmethod
from typing import Any

from excel_recipe_processor.core.config_schema import (
    FAMILY_BASE, FAMILY_EXPORT, FAMILY_FILE_OPS, FAMILY_IMPORT, FAMILY_TRANSFORM,
    Schema, check_processor_schema,
)


logger = logging.getLogger(__name__)

step_desc = 'step_description'
proc_type = 'processor_type'

class StepProcessorError(Exception):
    """Raised when a step processor encounters an error during execution."""
    pass


class BaseStepProcessor(ABC):
    """
    Abstract base class for all step processors.
    
    All step types (filter_data, pivot_table, etc.) inherit from this class
    and implement the execute method.
    """

    # Whether the recipe loader should insist on the standard stage fields.
    #
    # Most processors read one stage and write another. A few do not:
    # create_stage invents a stage from inline data (no source_stage); both
    # it and copy_stage name their output with the standard 'save_to_stage'
    # since the 2026-08-13 standardization.
    # Declaring it here keeps the loader from having to carry a hardcoded list
    # of exceptions that drifts out of step with the processors themselves.
    requires_source_stage = True
    requires_save_to_stage = True

    # FAMILY AND SCHEMA (2026-09-03). Each family class sets `family`; a
    # processor declares its own keys in config_schema(); full_schema()
    # merges the family contribution in. The merge is checked when the
    # class is DEFINED (see __init_subclass__): a processor cannot
    # redefine a family key or use a column-selector construct its
    # family does not offer. A processor with no config_schema() is
    # validated for stage keys only and logged as schema-less at load.
    family = FAMILY_BASE
    _full_schema = None

    @classmethod
    def config_schema(cls):
        """The processor's own keys, as a Schema; None until declared."""
        return None

    @classmethod
    def computed_stage_writes(cls, config: dict) -> list:
        """
        Stage names a step writes that its schema cannot name statically
        (built from a prefix at run time). The validation phase adds these
        to the stage graph. Default: none.
        """
        return []

    @classmethod
    def config_errors(cls, config: dict) -> list:
        """
        Defects knowable from the variable-resolved step config alone that
        the schema cannot express - a name that must match another list in
        the same step, say. The validation phase reports each returned
        message as an error for that step, so --validate catches them
        before any run; nothing here may touch files, stages or data.
        Default: none. (2026-11-02, born of a format_excel template typo
        that validated clean and ran for minutes before warning.)
        """
        return []

    @classmethod
    def full_schema(cls):
        """Family contribution merged with the processor's own schema, or None."""
        return cls._full_schema

    @classmethod
    def construction_schema(cls):
        """
        The full schema with the family's stage keys made optional: a direct
        caller may build a processor and hand it a frame with no stages in
        play, so whether a RECIPE named its stages is the pipeline's check,
        not the constructor's. Every other key is checked exactly as at load.
        """
        schema = cls.full_schema()
        if schema is None:
            return None
        cached = cls.__dict__.get('_construction_schema')
        if cached is not None:
            return cached
        from excel_recipe_processor.core.config_schema import Key, Schema
        relaxed = []
        for key in schema.keys.values():
            if key.kind in ('stage_in', 'stage_out') and key.required:
                relaxed.append(Key(key.name, key.kind, required=False, default=key.default,
                                   choices=key.choices, description=key.description))
            else:
                relaxed.append(key)
        cls._construction_schema = Schema(relaxed, schema.variants, schema.at_least_one)
        return cls._construction_schema

    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__(**kwargs)
        # The family classes themselves carry no schema; every concrete
        # processor must declare one (2026-09-04) - see below.
        if 'config_schema' in cls.__dict__:
            own = cls.config_schema()
            if own is None:
                cls._full_schema = None
                return
            if not isinstance(own, Schema):
                from excel_recipe_processor.core.config_schema import SchemaDefinitionError
                raise SchemaDefinitionError(f"{cls.__name__}.config_schema() must return a Schema")
            cls._full_schema = check_processor_schema(
                cls.family, own, cls.__name__, getattr(cls, 'writes_stage', True))
    
    def __init__(self, step_config: dict):
        """
        Initialize the step processor.
        
        Args:
            step_config: Dictionary containing step configuration from recipe
        """
        # Guard clause: step_config must be a dictionary
        if not isinstance(step_config, dict):
            raise StepProcessorError("Step configuration must be a dictionary")
        
        # Guard clause: step must have a type
        if proc_type not in step_config:
            raise StepProcessorError(f"Step configuration missing required '{proc_type}' field")
        
        step_type = step_config[proc_type]
        if not isinstance(step_type, str) or not step_type.strip():
            raise StepProcessorError(f"Step {proc_type} must be a non-empty string")
        
        self.step_config = step_config
        self.step_type = step_type
        self.step_name = step_config.get('step_description', f'Unnamed {step_type} step')

        # CONSTRUCTION-TIME SCHEMA CHECK (2026-09-04). The pipeline already
        # validates every step at load; this repeats the check for direct
        # callers - tests and tooling - so a config no recipe could carry
        # is refused wherever it is built, and the tests' own recipe
        # fragments cannot drift from the vocabulary the way stale keys
        # did through 2026-08/09. Unresolved {{tokens}} are tolerated here
        # because substitution is the pipeline's job, not the caller's.
        schema = type(self).construction_schema()
        if schema is not None:
            from excel_recipe_processor.core.config_schema import validate_config
            problems = validate_config(step_config, schema, '', True)
            if problems:
                raise StepProcessorError(
                    f"Step '{self.step_name}' ({step_type}) configuration rejected by its "
                    f"schema: " + '; '.join(problems)
                )
        
        self.source_stage = step_config.get('source_stage')
        self.save_to_stage = step_config.get('save_to_stage')
        self.confirm_stage_replacement = step_config.get('confirm_stage_replacement', False)

        # Retired vocabulary fails loud instead of being silently ignored
        if 'stage_description' in step_config:
            raise StepProcessorError(
                f"Step '{self.step_name}': 'stage_description' is retired. "
                f"Stage descriptions live in the recipe's declared stages "
                f"block under 'description'; steps generate their own."
            )
        
        # Guard clause: step_name must be a string if provided
        if 'step_description' in step_config and not isinstance(self.step_name, str):
            raise StepProcessorError("Step 'step_description' must be a string")
        
        logger.debug(f"Initialized {self.__class__.__name__} for step: {self.step_name}")
    
    @abstractmethod
    def execute(self, data: Any) -> Any:
        """
        Execute the step on the provided data.
        
        Args:
            data: Input data to process (typically pandas DataFrame)
            
        Returns:
            Processed data
            
        Raises:
            StepProcessorError: If step execution fails
        """
        pass
    
    def validate_required_fields(self, required_fields: list) -> None:
        """
        Validate that required configuration fields are present.
        
        Args:
            required_fields: List of required field names
            
        Raises:
            StepProcessorError: If any required fields are missing
        """
        # Guard clause: required_fields must be a list
        if not isinstance(required_fields, list):
            raise StepProcessorError("Required fields must be provided as a list")
        
        missing_fields = []
        for field in required_fields:
            # Guard clause: each field name must be a string
            if not isinstance(field, str):
                raise StepProcessorError(f"Field name must be a string, got: {type(field)}")
            
            if field not in self.step_config:
                missing_fields.append(field)
        
        if missing_fields:
            raise StepProcessorError(
                f"Step '{self.step_name}' missing required fields: {', '.join(missing_fields)}"
            )
    
    def get_config_value(self, key: str, default: Any = None) -> Any:
        """
        Get a configuration value with optional default.
        
        Args:
            key: Configuration key to retrieve
            default: Default value if key not found
            
        Returns:
            Configuration value or default
        """
        # Guard clause: key must be a string
        if not isinstance(key, str):
            raise StepProcessorError("Configuration key must be a string")
        
        return self.step_config.get(key, default)
    
    def validate_data_not_empty(self, data: Any) -> None:
        """
        Refuse input that is not a table at all: None, or a frame with no
        COLUMNS. A frame with columns and no ROWS is accepted.

        EMPTY IS A VALUE, NOT A FAILURE (2026-12-03, designed with Kris).
        Until this date a zero-row frame stopped the recipe here, in about
        a dozen processors, while three others warned and five never
        checked - and a recipe with an optional branch (a conflict report
        when two downloads share no vans) died the first time the branch
        had nothing in it. A transform now does its work on whatever rows
        it is given, none included, and returns the columns it would have
        returned. Whether a stage is ALLOWED to be empty is a separate
        statement, made where it matters and nowhere else:

            settings.stages:  must_have_rows: true     (StageManager.save_stage)
            export_file:      empty_stage_policy: error
            verify_stage_data rules

        and execute_stage_to_stage warns at the step where rows first
        become none, so the cause is in the log. The name is kept because
        seventeen processors call it; what it guards against is narrower.

        Raises:
            StepProcessorError: If data is None or has no columns
        """
        if data is None:
            raise StepProcessorError(f"Step '{self.step_name}' received None data")
        
        # A pandas DataFrame with no columns is not a table; with columns
        # and no rows it is an empty one, and that is fine
        if hasattr(data, 'columns') and hasattr(data, 'empty'):
            if len(data.columns) == 0:
                raise StepProcessorError(
                    f"Step '{self.step_name}' received a DataFrame with no columns; "
                    f"an empty table still has its columns, so this is a missing or failed input"
                )
            return
        
        # Check for lists
        if isinstance(data, list) and len(data) == 0:
            raise StepProcessorError(f"Step '{self.step_name}' received empty list")
        
        # Check for dictionaries
        if isinstance(data, dict) and len(data) == 0:
            raise StepProcessorError(f"Step '{self.step_name}' received empty dictionary")
    
    def log_step_start(self) -> None:
        """Log the start of step execution and start the step's clock."""
        self._step_started_at = time.perf_counter()
        logger.info(f"Executing step: '{self.step_name}' ({self.step_type})")
    
    def log_step_complete(self, result_info: str = "") -> None:
        """
        Log the completion of step execution.
        
        Args:
            result_info: Optional information about the result
        """
        # Elapsed since log_step_start, when the step used it. Guard clause
        # rather than hasattr-and-hope: a processor that never called
        # log_step_start simply gets no timing rather than a crash.
        started = getattr(self, '_step_started_at', None)
        elapsed_text = f" ({time.perf_counter() - started:.3f}s)" if started else ""

        if result_info:
            logger.info(f"Completed step: '{self.step_name}'{elapsed_text}")
            logger.info(f" - {result_info}")
        else:
            logger.info(f"Completed step: '{self.step_name}'{elapsed_text}")
    
    def log_step_error(self, error: Exception) -> None:
        """
        Log step execution error.
        
        Args:
            error: Exception that occurred
        """
        logger.error(f"Error in step '{self.step_name}': {error}")
    
    def load_input_data(self) -> pd.DataFrame:
        """Load input data from source_stage."""
        if not self.source_stage:
            raise StepProcessorError(f"Step '{self.step_name}' requires source_stage")
        
        from excel_recipe_processor.core.stage_manager import StageManager
        return StageManager.load_stage(self.source_stage)
    
    def save_output_data(self, data) -> None:
        """Save output data to save_to_stage."""
        if not self.save_to_stage:
            raise StepProcessorError(f"Step '{self.step_name}' requires save_to_stage")
        
        from excel_recipe_processor.core.stage_manager import StageManager
        StageManager.save_stage(
            stage_name=self.save_to_stage,
            data=data,
            description=f"Result from '{self.step_name}'",
            step_name=self.step_name,
            confirm_replacement=self.confirm_stage_replacement
        )
    
    def execute_stage_to_stage(self) -> pd.DataFrame:
        """Execute complete stage-to-stage operation."""

        # Processors call this themselves when executed:
        # self.log_step_start()
        
        # Load input
        input_data = self.load_input_data()
        
        # Process
        result = self.execute(input_data)

        # WHERE ROWS BECOME NONE (2026-12-03): transforms pass an empty
        # table along, so the step that MADE it empty says so, once - the
        # place to look when a later stage turns out empty. Empty in, empty
        # out is the ordinary continuation and stays quiet.
        #
        # INFO, not a warning: a filter that keeps nothing is the DESIGNED
        # result for every "usually empty" report (no conflicts, no future
        # dates), and a warning that fires on the designed shape trains
        # people to ignore warnings. A stage whose emptiness IS a problem
        # is declared must_have_rows, and that halts.
        if (getattr(self, 'writes_stage', True)
                and hasattr(input_data, 'columns') and hasattr(result, 'columns')
                and len(input_data) > 0 and len(result) == 0):
            logger.info(
                f"   ∅ '{self.step_name}': {len(input_data):,} row(s) in, 0 out - "
                f"later steps reading this stage work on an empty table"
            )
        
        # Save output - a CHECK (writes_stage = False) reads and writes nothing
        if getattr(self, 'writes_stage', True):
            self.save_output_data(result)
            self.log_step_complete(f"processed {len(result)} rows")
        else:
            self.log_step_complete(f"checked {len(result)} rows")
        return result
    
    def __str__(self) -> str:
        """String representation of the step processor."""
        return f"{self.__class__.__name__}(name='{self.step_name}', {proc_type}='{self.step_type}')"
    
    def __repr__(self) -> str:
        """Developer representation of the step processor."""
        return f"{self.__class__.__name__}(step_config={self.step_config})"


    def get_capabilities(self) -> dict:
        """Generic default; processors override with their own capabilities."""
        return {
            'description': f"{self.step_type} step processor",
            'note': 'this processor has not published detailed capabilities',
        }

    def get_usage_examples(self) -> dict:
        """
        Default: load this processor's examples from its external YAML file.

        Every processor keeps a _examples/<type>_examples.yaml; most modules
        carried an identical three-line method doing exactly this load, and
        nine never did - making usage examples error for them alone. The
        base default closes that gap for every processor at once, and makes
        the per-module boilerplate deletable. Overriding still works for
        any processor that needs something dynamic.
        """
        from excel_recipe_processor.utils.processor_examples_loader import load_processor_examples
        return load_processor_examples(self.step_type)


class StepProcessorRegistry:
    """
    Registry for mapping step types to their processor classes.
    
    This allows the system to dynamically create the correct processor
    for each step type defined in a recipe.
    """
    
    def __init__(self):
        """Initialize the registry."""
        self._processors = {}
    
    def register(self, step_type: str, processor_class: type) -> None:
        """
        Register a processor class for a step type.
        
        Args:
            step_type: String identifier for the step type
            processor_class: Class that inherits from BaseStepProcessor
            
        Raises:
            StepProcessorError: If registration is invalid
        """
        # Guard clauses
        if not isinstance(step_type, str) or not step_type.strip():
            raise StepProcessorError("Step type must be a non-empty string")
        
        if not isinstance(processor_class, type):
            raise StepProcessorError("Processor must be a class")
        
        if not issubclass(processor_class, BaseStepProcessor):
            raise StepProcessorError(
                f"Processor class {processor_class.__name__} must inherit from BaseStepProcessor"
            )

        # Every processor declares its step schema (2026-09-04): without one
        # the validation phase cannot check its steps, so registration is
        # where the framework enforces the rule. See docs/WRITING_A_PROCESSOR.md.
        if processor_class.full_schema() is None:
            raise StepProcessorError(
                f"Processor class {processor_class.__name__} declares no config_schema(); "
                f"every processor must declare one (docs/WRITING_A_PROCESSOR.md)"
            )
        
        self._processors[step_type] = processor_class
        logger.debug(f"Registered processor for step type: {step_type}")
    
    def get_processor_class(self, step_type: str) -> type:
        """
        Get the processor class for a step type.
        
        Args:
            step_type: Step type to look up
            
        Returns:
            Processor class
            
        Raises:
            StepProcessorError: If step type is not registered
        """
        # Guard clause
        if not isinstance(step_type, str):
            raise StepProcessorError("Step type must be a string")
        
        if step_type not in self._processors:
            available_types = list(self._processors.keys())
            raise StepProcessorError(
                f"Unknown step type: {step_type}. "
                f"Available types: {', '.join(available_types) if available_types else 'none'}"
            )
        
        return self._processors[step_type]
    
    def create_processor(self, step_config: dict) -> BaseStepProcessor:
        """
        Create a processor instance for a step configuration.
        
        Args:
            step_config: Step configuration dictionary
            
        Returns:
            Initialized processor instance
            
        Raises:
            StepProcessorError: If processor creation fails
        """
        # Guard clause
        if not isinstance(step_config, dict):
            raise StepProcessorError("Step configuration must be a dictionary")
        
        if proc_type not in step_config:
            raise StepProcessorError(f"Step configuration missing {proc_type} field")
        
        step_type = step_config[proc_type]
        processor_class = self.get_processor_class(step_type)
        
        try:
            return processor_class(step_config)
        except Exception as e:
            raise StepProcessorError(f"Failed to create processor for step type '{step_type}': {e}")
    
    def get_registered_types(self) -> list:
        """
        Get list of all registered step types.
        
        Returns:
            List of registered step type strings
        """
        return list(self._processors.keys())


# Global registry instance
registry = StepProcessorRegistry()


class TransformBaseProcessor(BaseStepProcessor):
    """
    Base class for processors that transform in-memory data: read one
    stage, return one stage. The medium is never a file, so the only way
    such a processor can name columns is by header string - the family
    offers the name_list construct and nothing positional (2026-09-03).
    Execution goes through execute_stage_to_stage(), unchanged.

    writes_stage = False declares a CHECK: a transform that reads a stage
    and writes nothing (verify_columns). The family then contributes no
    save_to_stage and the stage graph records a read only.
    """
    family = FAMILY_TRANSFORM
    writes_stage = True


class ImportBaseProcessor(BaseStepProcessor):
    """Base class for processors that import data (create stages)."""
    family = FAMILY_IMPORT
    
    def __init__(self, step_config: dict):
        super().__init__(step_config)
        
        # Import processors don't need source_stage
        self.source_stage = None
        
        # But they must have save_to_stage
        if not self.save_to_stage:
            raise StepProcessorError(f"Import step '{self.step_name}' requires save_to_stage")
    
    def execute(self, data=None):
        """Execute import operation (implements BaseStepProcessor abstract method)."""
        return self.execute_import()
    
    def execute_import(self) -> pd.DataFrame:
        """Execute import operation."""
        self.log_step_start()
        
        # Load data (implemented by subclass)
        data = self.load_data()
        
        # Save to stage
        self.save_output_data(data)
        
        self.log_step_complete(f"imported {len(data)} rows")
        return data
    
    def save_output_data(self, data) -> None:
        """Save output data to save_to_stage."""
        from excel_recipe_processor.core.stage_manager import StageManager
        StageManager.save_stage(
            stage_name=self.save_to_stage,
            data=data,
            description=f"Imported via step: '{self.step_name}'",
            step_name=self.step_name,
            confirm_replacement=self.confirm_stage_replacement
        )
    
    @abstractmethod
    def load_data(self) -> pd.DataFrame:
        """Load data from source (file, etc.)."""
        pass


class ExportBaseProcessor(BaseStepProcessor):
    """Base class for processors that export data (consume stages)."""
    family = FAMILY_EXPORT
    
    def __init__(self, step_config: dict):
        super().__init__(step_config)
        
        # Export processors don't need save_to_stage
        self.save_to_stage = None
        
        # But they must have source_stage
        if not self.source_stage:
            raise StepProcessorError(f"Export step '{self.step_name}' requires source_stage")
    
    def execute(self, data=None):
        """Execute export operation (implements BaseStepProcessor abstract method)."""
        self.execute_export()
        # Export processors don't return data, but execute() expects return value
        return self.load_input_data()  # Return the source data for consistency
    
    def execute_export(self) -> None:
        """Execute export operation."""
        self.log_step_start()
        
        # Load from stage
        data = self.load_input_data()
        
        # Save data (implemented by subclass)
        self.save_data(data)
        
        self.log_step_complete(f"exported {len(data)} rows")
    
    def load_input_data(self) -> pd.DataFrame:
        """Load input data from source_stage."""
        from excel_recipe_processor.core.stage_manager import StageManager
        return StageManager.load_stage(self.source_stage)
    
    @abstractmethod
    def save_data(self, data: pd.DataFrame) -> None:
        """Save data to destination (file, etc.)."""
        pass


class FileOpsBaseProcessor(BaseStepProcessor):
    """
    Base class for processors that perform file operations without stage I/O.
    
    These processors manipulate external files (formatting, conversion, backup, etc.)
    without participating in the data pipeline. They don't consume or produce 
    meaningful stage data - they just perform file operations as side effects.
    
    Examples: format_excel, convert_file_format, backup_files, create_charts

    The only family in which a positional Excel ref is a legal way to
    name a column (column_names / column_refs pairs, typed item lists).
    """
    family = FAMILY_FILE_OPS
    
    def __init__(self, step_config: dict):
        super().__init__(step_config)
        
        # File operation processors don't use the stage system
        self.source_stage = None
        self.save_to_stage = None
        
        # They should have some kind of file target though
        # Subclasses can override this validation if needed
        self._validate_file_operation_config()
    
    def _validate_file_operation_config(self):
        """
        Validate that file operation has required configuration.
        
        Base implementation checks for common file operation fields.
        Subclasses can override for specific requirements.
        """
        # Most file operations need some kind of target file
        common_file_fields = ['target_file', 'input_file', 'output_file', 'file_path']
        
        has_file_field = any(
            self.get_config_value(field) is not None 
            for field in common_file_fields
        )
        
        if not has_file_field:
            # This is just a warning - some file ops might not need these
            logger.debug(f"File operation step '{self.step_name}' has no standard file fields")
    
    def execute(self, data=None) -> pd.DataFrame:
        """
        Execute file operation (implements BaseStepProcessor abstract method).
        
        Args:
            data: Pipeline data (ignored for file operations, may be None)
            
        Returns:
            Empty DataFrame (file operations don't produce meaningful data)
            
        Raises:
            StepProcessorError: If file operation fails
        """
        return self.execute_file_operation()
    
    def execute_file_operation(self) -> pd.DataFrame:
        """
        Execute the file operation with proper logging and error handling.
        
        Returns:
            Empty DataFrame (file operations are side effects)
            
        Raises:
            StepProcessorError: If file operation fails
        """
        self.log_step_start()
        
        try:
            # Perform the actual file operation (implemented by subclass)
            operation_result = self.perform_file_operation()
            
            # Log completion with operation-specific info
            self.log_step_complete(operation_result or "file operation completed")
            
            # Return empty DataFrame since file operations don't produce pipeline data
            return pd.DataFrame()
            
        except Exception as e:
            if isinstance(e, StepProcessorError):
                raise
            else:
                raise StepProcessorError(f"File operation failed in step '{self.step_name}': {e}")
    
    @abstractmethod
    def perform_file_operation(self) -> str:
        """
        Perform the specific file operation.
        
        This is where subclasses implement their file manipulation logic.
        
        Returns:
            String describing what was accomplished (for logging)
            Examples: "formatted 3 sheets in report.xlsx"
                     "converted report.xlsx to report.pdf"
                     "backed up 5 files to backup/"
                     
        Raises:
            Exception: Any file operation errors (will be wrapped in StepProcessorError)
        """
        pass
    
    def get_operation_type(self) -> str:
        """
        Get the type of file operation this processor performs.
        
        Used for logging and error messages. Subclasses can override.
        
        Returns:
            String describing the operation type
        """
        return "file_operation"
