import torch

from MachineLearning.Models.MyModelBase import MyModelBase
import torch.nn as nn


class Linear2_GRU(MyModelBase):
    @classmethod
    def id(cls) -> str:
        return "Linear2_GRU"

    HIDDEN_SIZE = 64
    NUM_LAYER = 2
    DROPOUT = 0.2

    LINEAR_OUT_SIZE = 32

    def __init__(self, loss_fn, features):
        super().__init__(loss_fn)

        self.spectral_encoder_layers = nn.Sequential(
            nn.Linear(features, 32),
            nn.LayerNorm(32),
            nn.GELU(),

            nn.Linear(32, Linear2_GRU.LINEAR_OUT_SIZE),
            nn.LayerNorm(Linear2_GRU.LINEAR_OUT_SIZE),
            nn.GELU(),
        )

        self.gru_layer = nn.GRU(input_size=features + Linear2_GRU.LINEAR_OUT_SIZE,
                                hidden_size=Linear2_GRU.HIDDEN_SIZE,
                                num_layers=Linear2_GRU.NUM_LAYER,
                                dropout=Linear2_GRU.DROPOUT,
                                batch_first=True)

        self.head = nn.Sequential(
            nn.Linear(self.HIDDEN_SIZE, 32),
            nn.GELU(),
            nn.Dropout(self.DROPOUT),
            nn.Linear(32, 1)
        )

    def forward(self, x):
        # x -> [batch, y, bands]
        # x =  [   [ [y1_b ,y1_g ,y1_r ,y1_n] , [y2_b ,y2_g ,y2_r ,y2_n] , ... ], ...   ]

        s_encoded = self.spectral_encoder_layers(x)

        combined_w_in = torch.cat([x, s_encoded], dim=-1)
        _, h = self.gru_layer(combined_w_in)

        out = self.head(h[-1])
        return out.squeeze(-1)
