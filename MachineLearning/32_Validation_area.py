import numpy as np
import pandas as pd
import torch
from torch import nn
import importlib
import rasterio
from sklearn.metrics import confusion_matrix, classification_report
from pathlib import Path
from torch.utils.data import Dataset, DataLoader

from ProcessingStrategy import NDWI_waterStrategy, ProcessStrategy
from ProcessingStrategy import ProcessStrategy, AllBandsStrategy, NDVIStrategy

training_f = importlib.import_module('30_Training')
MyGRU = training_f.MyGRU
QuarterBandsDataset = training_f.QuarterBandsDataset



def Test_on_validation_dataset(model_dir:Path):

    SPECTRAIL_INVENTORY = "/home/main/repositories/RemoteSensing/Qarterly_mosaics_30m_VelkaFatra/inventory.csv"
    FOREST_MASK_PATH = "/home/main/repositories/RemoteSensing/MachineLearning/dataset/cropped_forest_mask_slovakia.tif"
    VALID_PATH = "/home/main/repositories/RemoteSensing/MachineLearning/dataset/valid.csv"

    MODEL_PATH = model_dir / "BestModel.pt"

    YEARLY_METRICS_PATH= model_dir / "Validation_predictions" / "yearly_metrics.csv"
    OVERALL_METRICS_PATH = model_dir / "Validation_predictions" / "overall_metrics.csv"
    PREDICTIONS_DIR = model_dir / "Validation_predictions"



    device = torch.device('cuda' if torch.cuda.is_available() else 'cpu')

    loss_fn = nn.BCEWithLogitsLoss()

    #load_model
    checkpoint = torch.load(MODEL_PATH, map_location='cpu', weights_only=False)
    state = checkpoint['model_state_dict']

    strategy_id = checkpoint['process_strategy']
    strategy_type = ProcessStrategy.get_strategy(strategy_id)
    strategy = strategy_type()

    model = MyGRU(loss_fn, strategy.num_of_features())
    model.load_state_dict(state)
    model.to(device)
    model.eval()



    dsValid = QuarterBandsDataset(SPECTRAIL_INVENTORY, VALID_PATH, strategy)
    dataloaderValid = DataLoader(dsValid, batch_size=128, shuffle=False,
                                 num_workers=6,
                                 pin_memory=True,
                                 prefetch_factor=2,
                                 persistent_workers=False,
                                 )

    _, _, preds, trues = model.evaluate(dataloaderValid)

    tn, fp, fn, tp = confusion_matrix(trues, preds, labels=[0, 1]).ravel()
    accuracy = (tp + tn) / (tp + tn + fp + fn)
    precision = tp / (tp + fp) if (tp + fp) > 0 else 0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 0
    specificity = tn / (tn + fp) if (tn + fp) > 0 else 0
    f1 = (
        2 * precision * recall / (precision + recall)
        if (precision + recall) > 0 else 0
    )

    print(f"\nConfusion matrix:\n{np.array([[tn, fp], [fn, tp]])}")
    print(f"Accuracy:          {accuracy:.4f}")
    print(f"Precision:         {precision:.4f}")
    print(f"Recall:            {recall:.4f}")
    print(f"Specificity:       {specificity:.4f}")
    print(f"F1-score:          {f1:.4f}")


    OVERALL_METRICS_PATH.parent.mkdir(parents=True, exist_ok=True)

    with open(OVERALL_METRICS_PATH, 'w') as f:
        f.write("Confusion matrix\n")
        f.write(";;Truths\n")
        f.write(";;Pos;Neg\n")
        f.write(f"Predictions;Pos;{tp};{fp}\n")
        f.write(f";Neg;{fn};{tn}\n")
        f.write("\n")
        f.write(f"Accuracy;{accuracy:.4f}\n")
        f.write(f"Precision;{precision:.4f}\n")
        f.write(f"Recall;{recall:.4f}\n")
        f.write(f"Specificity;{specificity:.4f}\n")
        f.write(f"F1-score;{f1:.4f}\n")


if __name__ == "__main__":
    dirs = [p for p in Path("/home/main/repositories/RemoteSensing/MachineLearning/Experiment4_NDWI_water").iterdir() if p.is_dir() and p.name.startswith("Model_")]

    for d in dirs:
        # ------------------------------
        MODEL_BASE_DIR = d
        # ------------------------------
        print(MODEL_BASE_DIR)
        try:
            Test_on_validation_dataset(MODEL_BASE_DIR)
        except:
            print("    Failed")