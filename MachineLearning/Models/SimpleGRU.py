from torch import nn

from MachineLearning.Models import MyModelBase


class SimpleGRU(MyModelBase):
    HIDDEN_SIZE = 32
    NUM_LAYER = 1
    DROPOUT = 0.0

    @classmethod
    def id(cls) -> str:
        return "Simple_GRU"

    def __init__(self, loss_fn, features):
        super().__init__(loss_fn)

        self.gru = nn.GRU(input_size=features, hidden_size=SimpleGRU.HIDDEN_SIZE, num_layers=SimpleGRU.NUM_LAYER, dropout=SimpleGRU.DROPOUT, batch_first=True)
        self.head = nn.Linear(SimpleGRU.HIDDEN_SIZE, 1)


    def forward(self, x):
        _, h = self.gru(x)
        return self.head(h[-1]).squeeze(-1)
