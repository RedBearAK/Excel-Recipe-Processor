"""
Test the CopyStageProcessor functionality.
"""

import sys

import pandas as pd

from excel_recipe_processor.core.stage_manager import StageManager
from excel_recipe_processor.core.base_processor import StepProcessorError
from excel_recipe_processor.processors.copy_stage_processor import CopyStageProcessor


def create_sample_data():
    """Create sample DataFrame for testing."""
    return pd.DataFrame({
        'Customer_ID': ['C001', 'C002', 'C003', 'C004'],
        'Customer_Name': ['Alice Corp', 'Bob Industries', 'Charlie LLC', 'Delta Inc'],
        'Region': ['West', 'East', 'North', 'South'],
        'Order_Value': [1000, 2000, 1500, 800]
    })


def test_basic_copy_functionality():
    """Test basic stage saving functionality."""
    
    print("Testing basic copy functionality...")
    
    StageManager.initialize_stages(max_stages=10)
    
    try:
        test_df = create_sample_data()
        
        step_config = {
            'processor_type': 'copy_stage',
            'step_description': 'Copy customer data',
            'save_to_stage': 'Customer Master Data',
            'description': 'Complete customer information for analysis'
        }
        
        processor = CopyStageProcessor(step_config)
        result = processor.execute(test_df)
        processor.save_output_data(result)
        
        # Check that input data is unchanged
        if not result.equals(test_df):
            print("✗ Input data was modified")
            return False
        
        # Check that stage was created
        if not StageManager.stage_exists('Customer Master Data'):
            print("✗ Stage was not created")
            return False
        
        # Check copied data integrity
        copied_data = StageManager.load_stage('Customer Master Data')
        if copied_data.equals(test_df):
            print("✓ Basic copy functionality worked correctly")
            return True
        else:
            print("✗ Copied data does not match input data")
            return False
            
    finally:
        StageManager.cleanup_stages()


def test_overwrite_behavior():
    """Test stage overwrite behavior."""
    
    print("\nTesting overwrite behavior...")
    
    StageManager.initialize_stages(max_stages=10)
    
    try:
        test_df1 = create_sample_data()
        test_df2 = pd.DataFrame({
            'Product_ID': ['P001', 'P002'],
            'Product_Name': ['Widget A', 'Gadget B']
        })
        
        # Copy initial stage
        step_config = {
            'processor_type': 'copy_stage',
            'save_to_stage': 'Test Overwrite Stage',
            'description': 'Initial data'
        }
        
        processor = CopyStageProcessor(step_config)
        processor.save_output_data(processor.execute(test_df1))
        
        # Verify initial copy
        copied_data = StageManager.load_stage('Test Overwrite Stage')
        if not copied_data.equals(test_df1):
            print("✗ Initial copy failed")
            return False
        
        # Try to copy again without overwrite (should fail)
        try:
            processor.save_output_data(processor.execute(test_df2))
            print("✗ Should have failed without overwrite=true")
            return False
        except StepProcessorError as e:
            print(f"✓ Correctly prevented overwrite: {e}")
        
        # Now with overwrite=true
        step_config['overwrite'] = True
        step_config['description'] = 'Overwritten data'
        
        processor = CopyStageProcessor(step_config)
        processor.save_output_data(processor.execute(test_df2))
        processor.save_output_data(test_df2)
        
        # Verify stage was overwritten
        copied_data = StageManager.load_stage('Test Overwrite Stage')
        if copied_data.equals(test_df2):
            print("✓ Overwrite behavior worked correctly")
            return True
        else:
            print("✗ Overwrite failed")
            return False
            
    finally:
        StageManager.cleanup_stages()


def test_metadata_tracking():
    """Test that stage metadata is properly tracked."""
    
    print("\nTesting metadata tracking...")
    
    StageManager.initialize_stages(max_stages=10)
    
    try:
        test_df = create_sample_data()
        
        step_config = {
            'processor_type': 'copy_stage',
            'step_description': 'Copy for metadata test',
            'save_to_stage': 'Metadata Test Stage', 
            'description': 'Stage created for testing metadata tracking'
        }
        
        processor = CopyStageProcessor(step_config)
        processor.save_output_data(processor.execute(test_df))
        # Check metadata
        stage_info = StageManager.list_stages()
        metadata = stage_info.get('Metadata Test Stage', {})
        
        expected_description = 'Stage created for testing metadata tracking'
        expected_step_name = 'Copy for metadata test'
        expected_rows = len(test_df)
        expected_columns = len(test_df.columns)
        
        if (metadata.get('description') == expected_description and
            metadata.get('step_name') == expected_step_name and
            metadata.get('rows') == expected_rows and
            metadata.get('columns') == expected_columns and
            'created_at' in metadata and
            'memory_usage_mb' in metadata):
            print("✓ Metadata tracking worked correctly")
            return True
        else:
            print(f"✗ Metadata tracking failed: {metadata}")
            return False
            
    finally:
        StageManager.cleanup_stages()


def test_multiple_stages():
    """Test saving multiple stages."""
    
    print("\nTesting multiple stages...")
    
    StageManager.initialize_stages(max_stages=10)
    
    try:
        customer_df = create_sample_data()
        product_df = pd.DataFrame({
            'Product_ID': ['P001', 'P002', 'P003'],
            'Product_Name': ['Widget A', 'Widget B', 'Gadget X'],
            'Category': ['Electronics', 'Electronics', 'Hardware']
        })
        
        # Copy first stage
        step_config1 = {
            'processor_type': 'copy_stage',
            'save_to_stage': 'Customer Data',
            'description': 'Customer master data'
        }
        
        processor1 = CopyStageProcessor(step_config1)
        processor1.save_output_data(processor1.execute(customer_df))
        
        # Copy second stage
        step_config2 = {
            'processor_type': 'copy_stage',
            'save_to_stage': 'Product Catalog',
            'description': 'Product master data'
        }
        
        processor2 = CopyStageProcessor(step_config2)
        processor2.save_output_data(processor2.execute(product_df))
        # Verify both stages exist
        stage_summary = StageManager.get_stage_summary()
        
        if (stage_summary['total_stages'] == 2 and
            StageManager.stage_exists('Customer Data') and
            StageManager.stage_exists('Product Catalog')):
            print("✓ Multiple stages copied correctly")
            return True
        else:
            print(f"✗ Multiple stages failed: {stage_summary}")
            return False
            
    finally:
        StageManager.cleanup_stages()


def test_error_handling():
    """Test error handling for various invalid configurations."""
    
    print("\nTesting error handling...")
    
    StageManager.initialize_stages(max_stages=10)
    
    try:
        test_df = create_sample_data()
        
        # Test missing stage_name
        try:
            bad_config = {
                'processor_type': 'copy_stage',
                'step_description': 'Missing stage name'
            }
            processor = CopyStageProcessor(bad_config)
            processor.save_output_data(processor.execute(test_df))
            print("✗ Should have failed with missing save_to_stage")
            return False
        except StepProcessorError as e:
            print(f"✓ Caught expected error for missing save_to_stage: {e}")
        
        # Test reserved stage name
        try:
            bad_config = {
                'processor_type': 'copy_stage',
                'save_to_stage': 'input'  # Reserved name
            }
            processor = CopyStageProcessor(bad_config)
            processor.save_output_data(processor.execute(test_df))
            print("✗ Should have failed with reserved stage name")
            return False
        except StepProcessorError as e:
            print(f"✓ Caught expected error for reserved name: {e}")
        
        # # Test empty DataFrame
        # empty_df = pd.DataFrame()
        # step_config = {
        #     'processor_type': 'copy_stage',
        #     'save_to_stage': 'Empty Stage'
        # }
        
        # # This should work (empty DataFrames are allowed)
        # processor = CopyStageProcessor(step_config)
        # result = processor.execute(empty_df)
        
        # if StageManager.stage_exists('Empty Stage'):
        #     print("✓ Empty DataFrame copy handled correctly")
        # else:
        #     print("✗ Empty DataFrame copy failed")
        #     return False

        # A frame with no COLUMNS is refused; a frame with columns and no
        # rows is an empty table and copies like any other (2026-12-03)
        empty_df = pd.DataFrame()
        step_config = {
            'processor_type': 'copy_stage',
            'save_to_stage': 'Empty Stage'
        }

        try:
            processor = CopyStageProcessor(step_config)
            processor.save_output_data(processor.execute(empty_df))
            print("✗ Should have refused a DataFrame with no columns")
            return False
        except StepProcessorError as e:
            if "no columns" in str(e):
                print("✓ A DataFrame with no columns is refused")
            else:
                print(f"✗ Unexpected error: {e}")
                return False

        zero_rows = pd.DataFrame({'A': pd.Series(dtype='object'), 'B': pd.Series(dtype='float64')})
        copied = CopyStageProcessor({'processor_type': 'copy_stage', 'save_to_stage': 'Zero Rows Stage'}).execute(zero_rows)
        if len(copied) != 0 or list(copied.columns) != ['A', 'B']:
            print(f"✗ A table with no rows should copy as it is, got {copied.shape}")
            return False
        print("✓ A table with columns and no rows copies as an empty table")

        print("✓ Error handling worked correctly")
        return True
        
    finally:
        StageManager.cleanup_stages()


def test_stage_limit_enforcement():
    """Test that stage limits are enforced."""
    
    print("\nTesting stage limit enforcement...")
    
    # Initialize with very low limit
    StageManager.initialize_stages(max_stages=2)
    
    try:
        test_df = create_sample_data()
        
        # Create first stage
        step_config1 = {
            'processor_type': 'copy_stage',
            'save_to_stage': 'Stage 1'
        }
        processor1 = CopyStageProcessor(step_config1)
        processor1.save_output_data(processor1.execute(test_df))
        # Create second stage
        step_config2 = {
            'processor_type': 'copy_stage',
            'save_to_stage': 'Stage 2'
        }
        processor2 = CopyStageProcessor(step_config2)
        processor2.save_output_data(processor2.execute(test_df))
        # Try to create third stage (should fail)
        try:
            step_config3 = {
                'processor_type': 'copy_stage',
                'save_to_stage': 'Stage 3'
            }
            processor3 = CopyStageProcessor(step_config3)
            processor3.save_output_data(processor3.execute(test_df))
            print("✗ Should have failed with stage limit exceeded")
            return False
        except StepProcessorError as e:
            if "Maximum number of stages" in str(e):
                print("✓ Stage limit enforcement worked correctly")
                return True
            else:
                print(f"✗ Unexpected error: {e}")
                return False
                
    finally:
        StageManager.cleanup_stages()


def test_data_isolation():
    """Test that copied data is properly isolated (copies)."""
    
    print("\nTesting data isolation...")
    
    StageManager.initialize_stages(max_stages=10)
    
    try:
        test_df = create_sample_data()
        
        # Copy stage
        step_config = {
            'processor_type': 'copy_stage',
            'save_to_stage': 'Isolation Test'
        }
        
        processor = CopyStageProcessor(step_config)
        processor.save_output_data(processor.execute(test_df))
        # Modify original DataFrame
        test_df.loc[0, 'Customer_Name'] = 'MODIFIED'
        
        # Check that copied data was not affected
        copied_data = StageManager.load_stage('Isolation Test')
        
        if copied_data.loc[0, 'Customer_Name'] != 'MODIFIED':
            print("✓ Data isolation worked correctly")
            return True
        else:
            print("✗ Data isolation failed - original data was not copied")
            return False
            
    finally:
        StageManager.cleanup_stages()


if __name__ == '__main__':
    success = True
    
    success &= test_basic_copy_functionality()
    success &= test_overwrite_behavior()
    success &= test_metadata_tracking()
    success &= test_multiple_stages()
    success &= test_error_handling()
    success &= test_stage_limit_enforcement()
    success &= test_data_isolation()
    
    if success:
        print("\n✓ All copy stage processor tests passed!")
    else:
        print("\n✗ Some copy stage processor tests failed!")
    
    # Show processor info
    processor = CopyStageProcessor({
        'processor_type': 'copy_stage',
        'save_to_stage': 'test'
    })
    print(f"\nProcessor capabilities: {list(processor.get_capabilities().keys())}")

    # A failed test must fail the module: this used to end 0 either way,
    # so a runner going by exit codes never saw a failure here (2026-12-03)
    sys.exit(0 if success else 1)
