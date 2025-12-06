"""
Ground Truth Loader for TrafficDB Dataset

Loads traffic density labels from ImageMaster file and provides
mapping between video filenames and their ground truth classifications.
"""

import pandas as pd
from pathlib import Path


class TrafficGroundTruth:
    """Load and manage TrafficDB ground truth labels"""
    
    def __init__(self, imagemaster_path='/opt/airflow/projects/vehicle_counting/data/ImageMaster'):
        """
        Initialize ground truth loader
        
        Args:
            imagemaster_path: Path to ImageMaster file
        """
        self.labels = self._load_labels(imagemaster_path)
    
    def _load_labels(self, path):
        """Load labels from ImageMaster file"""
        try:
            # Read ImageMaster file (tab-separated: index, filename, class)
            df = pd.read_csv(
                path,
                sep='\t',
                comment='#',
                names=['index', 'filename', 'traffic_class'],
                skipinitialspace=True
            )
            
            # Add .avi extension to filenames
            df['video_source'] = df['filename'] + '.avi'
            
            # Map traffic classes to numeric values for analysis
            class_mapping = {
                'light': 0,
                'medium': 1,
                'heavy': 2
            }
            df['class_numeric'] = df['traffic_class'].map(class_mapping)
            
            return df
        except Exception as e:
            print(f"Error loading ground truth: {e}")
            return pd.DataFrame()
    
    def get_label(self, video_source):
        """
        Get ground truth label for a video
        
        Args:
            video_source: Video filename (e.g., 'cctv052x2004080516x01646.avi')
        
        Returns:
            dict with traffic_class and class_numeric, or None if not found
        """
        match = self.labels[self.labels['video_source'] == video_source]
        if len(match) > 0:
            row = match.iloc[0]
            return {
                'traffic_class': row['traffic_class'],
                'class_numeric': row['class_numeric']
            }
        return None
    
    def get_all_labels(self):
        """Get all ground truth labels as DataFrame"""
        return self.labels[['video_source', 'traffic_class', 'class_numeric']].copy()
    
    def get_class_distribution(self):
        """Get distribution of traffic classes"""
        return self.labels['traffic_class'].value_counts().to_dict()
