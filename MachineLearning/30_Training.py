import copy
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
import torch
from torch import nn
import rasterio as rio
from torch.utils.data import Dataset, DataLoader

from MachineLearning.Models.Linear2_GRU import Linear2_GRU
from MachineLearning.ProcessingStrategy import AllBandsStrategy
from ProcessingStrategy import ProcessStrategy, NDVIStrategy

TRAIN_PATH = "/home/main/repositories/RemoteSensing/MachineLearning/dataset/train.csv"
VALID_PATH = "/home/main/repositories/RemoteSensing/MachineLearning/dataset/valid.csv"
SPECTRAIL_INVENTORY = "/home/main/repositories/RemoteSensing/Qarterly_mosaics_30m_VelkaFatra/inventory.csv"



class QuarterBandsDataset(Dataset):



    def __init__(self, spectral_bands_inventory:str, data_set:str, processStrategy:ProcessStrategy) -> None:
        super().__init__()

        self.bands_inventory = pd.read_csv(spectral_bands_inventory, sep=';')
        band_names = sorted(self.bands_inventory["Band"].unique())
        years = sorted(self.bands_inventory["Year"].unique())
        self.min_band_year = self.bands_inventory["Year"].min()
        self.bands_inventory = self.bands_inventory.set_index(["Year","Band"]).sort_index()

        self.data_set = pd.read_csv(data_set, sep=';')

        self.bands = []

        self.process_strategy = processStrategy


        for y in years:
            bands_in_y=[]
            for band in band_names:
                with rio.open(self.bands_inventory.loc[(y,band)]["Path"], "r") as src:
                    tiff = src.read(1)
                    bands_in_y.append(tiff)
            self.bands.append(bands_in_y)
        self.bands = np.array(self.bands)



    def __len__(self):
        return len(self.data_set)

    def __getitem__(self, index):
        observation = self.data_set.iloc[index]

        year = observation["Year"]
        posX = observation["PosX"]
        posY = observation["PosY"]

        bands_to_ret=[]

        year_to_index = int(year)-self.min_band_year

        bands_to_ret = self.bands[year_to_index - 2 : year_to_index + 2, :, posX, posY]

        # for y in range(year_to_index - 2, year_to_index + 2):
        #    bands_to_ret.append(self.bands[y, : , posX, posY]) # for point at [posX, posY] [year, band]
        # for y in range(year_to_index-2, year_to_index+2):
        #     bands_in_year_paths = self.bands_inventory[self.bands_inventory["Year"]==year].sort_values(by="Band")["Path"]
        #     bands_in_year = []
        #     for path in bands_in_year_paths:
        #         with rio.open(path, "r") as src:
        #             tiff = src.read(1)
        #             bands_in_year.append(tiff[observation["PosX"], observation["PosY"]])
        #
        #     bands.append(bands_in_year)

        #bands_to_ret = np.array(bands_to_ret)

        out_ready = self.process_strategy.preprocess(bands_to_ret)

        bands_tenser = torch.tensor(
            out_ready,
            dtype=torch.float32
        )

        label_tensor = torch.tensor(1 if (observation["Label"] == "Poz") else 0, dtype=torch.float32)

        return bands_tenser, label_tensor


#-----------------------------------------------


if __name__ == "__main__":
    EPOCHS = 100
    LEARNING_RATE = 0.001
    patience = 0
    PATIENCE_MAX = 10
    MIN_IMPROVEMENT = 0.01

    PROCESS_STRATEGY = AllBandsStrategy()

    curTime = datetime.now()

    BASE_DIR = Path("/home/main/repositories/RemoteSensing/MachineLearning/") / f"Model_{curTime.strftime("%Y%m%d%H%M%S")}"
    BEST_MODEL_SAVE = BASE_DIR / "BestModel.pt"
    PROGRESS_SAVE = BASE_DIR / "Progress.csv"

    BASE_DIR.mkdir(parents=True, exist_ok=True)

    print(f"Base directory: {BASE_DIR}")

    dsTrain = QuarterBandsDataset(SPECTRAIL_INVENTORY, TRAIN_PATH, PROCESS_STRATEGY)
    dataloaderTrain = DataLoader(dsTrain, batch_size=64, shuffle=True,
                                 num_workers=4,
                                 pin_memory=True,
                                 prefetch_factor=2,
                                 persistent_workers=True,
                                 )
    dsValid = QuarterBandsDataset(SPECTRAIL_INVENTORY, VALID_PATH, PROCESS_STRATEGY)
    dataloaderValid = DataLoader(dsValid, batch_size=124, shuffle=False,
                                 num_workers=2,
                                 pin_memory=True,
                                 prefetch_factor=2,
                                 persistent_workers=True,
                                 )

    device = torch.device('cuda' if torch.cuda.is_available() else 'cpu')
    print(device)


    loss_fn = nn.BCEWithLogitsLoss()
    model = Linear2_GRU(loss_fn, PROCESS_STRATEGY.num_of_features()).to(device)
    optimalizer = torch.optim.Adam(model.parameters(), lr=LEARNING_RATE)


    best_valid = -1
    best_saved = -1

    print("\nEvaluating...")
    avg_vloss, vcorrect, vpreds, vtrues = model.evaluate(dataloaderValid)
    vacc = vcorrect / len(vtrues) * 100
    t_avg_vloss, t_vcorrect, t_vpreds, t_vtrues = model.evaluate(dataloaderTrain)
    t_vacc = vcorrect / len(vtrues) * 100

    row = pd.DataFrame([{'epoch': 0, 'train_loss': t_avg_vloss, 'train_accuracy': t_vacc,
                         'validation_loss': avg_vloss, 'validation_accuracy': vacc}])
    row.to_csv(PROGRESS_SAVE, mode='w',
               header=True, index=False)
    print(f'\nEpoch 0/{EPOCHS}  train_acc={t_vacc:.3f}  validation_acc={vacc:.3f}  train_loss={t_avg_vloss:.4f}  validation_loss={avg_vloss:.4f}')

    for epoch in range(1, EPOCHS+1):
        patience += 1

        print(f"\nepoch {epoch}   patience {patience}")

        last_train_loss, last_train_acc = model.train_one_epoch(optimalizer, epoch, dataloaderTrain)

        print("\nEvaluating...")
        avg_vloss, vcorrect, vpreds, vtrues = model.evaluate(dataloaderValid)
        vacc = vcorrect / len(vtrues) * 100


        print(f'\nEpoch {epoch:02d}/{EPOCHS}  train_acc={last_train_acc:.3f}  '
              f'validation_acc={vacc:.3f}  train_loss={last_train_loss:.4f}  validation_loss={avg_vloss:.4f}')

        row = pd.DataFrame([{'epoch': epoch, 'train_loss': last_train_loss, 'train_accuracy': last_train_acc,
                             'validation_loss': avg_vloss, 'validation_accuracy': vacc}])
        row.to_csv(PROGRESS_SAVE, mode='a',
                   header=False, index=False)

        if vacc > best_saved:
            torch.save({'model_state_dict': copy.deepcopy(model.state_dict()),
                        'model_type_id': model.id(),
                        'learning_rate': LEARNING_RATE,
                        'process_strategy': PROCESS_STRATEGY.id(),
                        },
                       BEST_MODEL_SAVE)
            best_saved = vacc
            print(f"Better model saved to {BEST_MODEL_SAVE}")

        if vacc - best_valid >= MIN_IMPROVEMENT:
            patience = 0
            best_valid = vacc

        if(patience > PATIENCE_MAX):
            print(f"NO IMPROVEMENT FOR MORE THAN {patience} EPOCHS\nT E R M I N A T I N G")
            break


