from abc import abstractmethod

import torch
from torch import nn

class MyModelBase(nn.Module):
    _all_models: dict[str, type[MyModelBase]] = {}

    def __init_subclass__(cls, **kwargs) -> None:
        super().__init_subclass__(**kwargs)
        MyModelBase._all_models[cls.id()] = cls

    def __init__(self, loss_fn, prediction_handle = lambda output: (torch.sigmoid(output) > 0.5).int()):
        super().__init__()

        self.device = torch.device('cuda' if torch.cuda.is_available() else 'cpu')
        self.loss_fn = loss_fn
        self.prediction_handle = prediction_handle


    @classmethod
    @abstractmethod
    def id(cls) -> str:
        raise NotImplementedError


    def train_one_epoch(self, optimizer, epoch:int, data_loader:DataLoader):

        running_loss = 0.0
        total_correct = 0
        total_samples = 0

        self.train()
        for i, (x, y) in enumerate(data_loader):
            x, y = x.to(self.device), y.to(self.device)

            optimizer.zero_grad()

            logits = self(x)

            loss = self.loss_fn(logits, y)
            loss.backward()
            optimizer.step()

            running_loss += loss.item() * x.size(0)

            pred = self.prediction_handle(logits)
            total_correct += pred.eq(y.view_as(pred)).sum().item()
            total_samples += y.size(0)

            if i % 100 == 99:
                print("*", end="", flush=True)


        avg_loss = running_loss / total_samples
        avg_acc = total_correct / total_samples * 100
        return avg_loss, avg_acc
        # return last_loss, last_acc



    def evaluate(self, loader):
        self.eval()

        running_vloss = 0.0
        correct = 0
        trues = []
        predictions = []

        with torch.no_grad():
            for i, (data, target) in enumerate(loader):
                data = data.to(self.device)
                target = target.to(self.device)

                output = self(data)

                vloss = self.loss_fn(output, target)
                running_vloss += vloss.item()

                pred = self.prediction_handle(output)

                predictions.extend(pred.cpu().numpy())
                trues.extend(target.cpu().numpy())
                correct += pred.eq(target.view_as(pred)).sum().item()

                if(i%100==99):
                    print("*", end="", flush=True)

        avg_vloss = running_vloss / len(loader)
        return avg_vloss, correct, predictions, trues