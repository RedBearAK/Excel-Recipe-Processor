"""
Test script for the capabilities and validation tools.
Creates sample recipes and demonstrates the tools.
"""

import sys
import yaml

from pathlib import Path


def create_sample_recipes():
    """Create sample recipe files for testing."""
    
    # Sample 1: Valid van report style recipe. Kept in today's vocabulary:
    # a settings description, declared stages, and a stage in and out on
    # every step (it sat here in the pre-stage form, reported INVALID by
    # the validator under a file name that says valid, until 2026-12-03).
    stage_names = ['stg_demo_vans', 'stg_demo_products', 'stg_demo_canned', 'stg_demo_cans_named',
                   'stg_demo_with_details', 'stg_demo_regions', 'stg_demo_region_carrier_counts']
    valid_recipe = {
        'settings': {
            'description': 'Van report demo recipe',
            'stages': [{'stage_name': name, 'description': f'Demo stage {name}', 'protected': False}
                       for name in stage_names]
        },
        'recipe': [
            {
                'step_description': 'Import the van download',
                'processor_type': 'import_file',
                'input_file': 'vans.xlsx',
                'save_to_stage': 'stg_demo_vans'
            },
            {
                'step_description': 'Import the product list',
                'processor_type': 'import_file',
                'input_file': 'products.xlsx',
                'save_to_stage': 'stg_demo_products'
            },
            {
                'step_description': 'Filter for canned products',
                'processor_type': 'filter_data',
                'source_stage': 'stg_demo_vans',
                'save_to_stage': 'stg_demo_canned',
                'filters': [
                    {
                        'column': 'Product_Name',
                        'condition': 'contains',
                        'value': 'CANNED'
                    }
                ]
            },
            {
                'step_description': 'Replace FLESH with CANS',
                'processor_type': 'clean_data',
                'source_stage': 'stg_demo_canned',
                'save_to_stage': 'stg_demo_cans_named',
                'rules': [
                    {
                        'columns': ['Component'],
                        'action': 'replace',
                        'old_value': 'FLESH',
                        'new_value': 'CANS'
                    }
                ]
            },
            {
                'step_description': 'Lookup product details',
                'processor_type': 'lookup_data',
                'source_stage': 'stg_demo_cans_named',
                'save_to_stage': 'stg_demo_with_details',
                'lookup_stage': 'stg_demo_products',
                'match_col_in_main_data': 'Product_Code',
                'match_col_in_lookup_data': 'Product_Code',
                'lookup_columns': ['Category', 'Price']
            },
            {
                'step_description': 'Group by region',
                'processor_type': 'group_data',
                'source_stage': 'stg_demo_with_details',
                'save_to_stage': 'stg_demo_regions',
                'source_column': 'Product_Origin',
                'target_column': 'Region',
                'groups': {
                    'Bristol Bay': ['Dillingham', 'Naknek', 'Wood River'],
                    'Kodiak': ['Kodiak', 'Kodiak West'],
                    'PWS': ['Cordova', 'Seward', 'Valdez'],
                    'SE': ['Craig', 'Ketchikan', 'Petersburg', 'Sitka']
                }
            },
            {
                'step_description': 'Create pivot table',
                'processor_type': 'pivot_table',
                'source_stage': 'stg_demo_regions',
                'save_to_stage': 'stg_demo_region_carrier_counts',
                'index': ['Region'],
                'columns': ['Carrier'],
                'values': ['Van_Number'],
                'aggfunc': 'count'
            },
            {
                'step_description': 'Export the van report',
                'processor_type': 'export_file',
                'source_stage': 'stg_demo_region_carrier_counts',
                'output_file': 'van_report.xlsx'
            }
        ]
    }
    
    # Sample 2: Recipe with missing processor
    invalid_recipe = {
        'recipe': [
            {
                'step_description': 'Valid filter step',
                'processor_type': 'filter_data',
                'filters': [{'column': 'step_description', 'condition': 'equals', 'value': 'Test'}]
            },
            {
                'step_description': 'Invalid processor',
                'processor_type': 'nonexistent_processor',
                'some_config': 'value'
            },
            {
                'step_description': 'Another invalid processor',
                'processor_type': 'machine_learning_magic',
                'algorithm': 'predict_future'
            }
        ]
    }
    
    # Sample 3: Recipe with config errors
    broken_config_recipe = {
        'recipe': [
            {
                'step_description': 'Missing required fields',
                'processor_type': 'lookup_data'
                # Missing lookup_source, lookup_key, source_key, lookup_columns
            },
            {
                'step_description': 'Invalid filter',
                'processor_type': 'filter_data',
                'filters': 'this should be a list, not a string'
            }
        ]
    }
    
    # Save test recipes
    recipes = [
        ('valid_van_report.yaml', valid_recipe),
        ('invalid_processors.yaml', invalid_recipe),
        ('broken_config.yaml', broken_config_recipe)
    ]
    
    created_files = []
    for filename, recipe_data in recipes:
        filepath = Path(filename)
        with open(filepath, 'w') as f:
            yaml.dump(recipe_data, f, default_flow_style=False, sort_keys=False)
        created_files.append(filepath)
        print(f"✓ Created: {filename}")
    
    return created_files


def demo_capabilities_tools():
    """Demonstrate the capabilities and validation tools; True when the samples validate as named."""

    samples_as_expected = True
    
    print("🔧 Capabilities & Validation Tools Demo")
    print("=" * 50)
    
    # Create sample recipes
    print("\n📝 Creating sample recipes...")
    recipe_files = create_sample_recipes()
    
    # Demo 1: System capabilities overview
    print("\n" + "="*50)
    print("🔍 DEMO 1: System Capabilities Overview")
    print("="*50)
    
    try:
        # Import the comprehensive viewer we created
        sys.path.append('.')  # Make sure we can import our tools
        
        from test_comprehensive_capabilities import print_system_overview
        print_system_overview()
        
    except ImportError:
        print("⚠️  Capabilities viewer not found - run from correct directory")
        # Show basic capabilities instead
        from excel_recipe_processor.core.base_processor import registry
        available = registry.get_registered_types()
        print(f"Available processors: {len(available)}")
        for i, proc_type in enumerate(available, 1):
            print(f"  {i}. {proc_type}")
    
    # Demo 2: Recipe validation
    print("\n" + "="*50)
    print("🔍 DEMO 2: Recipe Validation")
    print("="*50)
    
    try:
        from test_recipe_validator import RecipeValidator
        validator = RecipeValidator()
        
        for recipe_file in recipe_files:
            print(f"\n📋 Validating: {recipe_file.name}")
            print("-" * 40)
            
            result = validator.validate_recipe_file(str(recipe_file))
            validator.print_validation_report(result)

            # The samples are named for what the validator should say of them
            should_be_clean = recipe_file.name.startswith('valid_')
            is_clean = not result['issues']
            if should_be_clean != is_clean:
                expected = 'no issues' if should_be_clean else 'issues'
                print(f"✗ {recipe_file.name}: expected {expected}, got {len(result['issues'])} issue(s)")
                samples_as_expected = False
            
    except ImportError:
        print("⚠️  Recipe validator not found")
        
        # Basic validation fallback
        from excel_recipe_processor.core.base_processor import registry
        from excel_recipe_processor.config.recipe_loader import RecipeLoader
        
        available_types = registry.get_registered_types()
        
        for recipe_file in recipe_files:
            print(f"\n📋 Basic validation: {recipe_file.name}")
            try:
                recipe_loader = RecipeLoader()
                recipe_data = recipe_loader.load_recipe_file(str(recipe_file))
                steps = recipe_loader.get_steps()
                
                valid_steps = 0
                for step in steps:
                    if step.get('processor_type') in available_types:
                        valid_steps += 1
                
                print(f"   Steps: {valid_steps}/{len(steps)} valid")
                if valid_steps == len(steps):
                    print("   ✅ Recipe is compatible")
                else:
                    print("   ⚠️  Recipe has issues")
                    
            except Exception as e:
                print(f"   ❌ Error: {e}")
    
    # Demo 3: Usage examples
    print("\n" + "="*50)
    print("💡 USAGE EXAMPLES")
    print("="*50)
    
    print("\n🔧 To view full system capabilities:")
    print("   python tests/comprehensive_capabilities.py")
    print("   python tests/comprehensive_capabilities.py --detailed")
    print("   python tests/comprehensive_capabilities.py --matrix")
    print("   python tests/comprehensive_capabilities.py --json")
    
    print("\n🔍 To validate recipes:")
    print("   python tests/recipe_validator.py valid_van_report.yaml")
    print("   python tests/recipe_validator.py invalid_processors.yaml")
    print("   python tests/recipe_validator.py --list")
    
    print("\n📊 To get processor-specific capabilities:")
    print("   from excel_recipe_processor.processors.lookup_data_processor import LookupDataProcessor")
    print("   processor = LookupDataProcessor({'processor_type': 'lookup_data', ...})")
    print("   print(processor.get_capabilities())")
    
    # Cleanup
    print(f"\n🧹 Cleaning up test files...")
    for file_path in recipe_files:
        if file_path.exists():
            file_path.unlink()
            print(f"   Removed: {file_path.name}")
    
    if samples_as_expected:
        print(f"\n🎉 Demo complete! Your system has comprehensive self-documentation capabilities.")
    else:
        print(f"\n❌ A sample recipe did not validate the way its name says")
    return samples_as_expected


if __name__ == '__main__':
    sys.exit(0 if demo_capabilities_tools() else 1)


# End of file #
