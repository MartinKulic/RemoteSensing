from abc import ABC, abstractmethod
from enum import IntEnum
import numpy as np
from numpy.typing import NDArray



# class SentinelBandNames(Enum):
#     BLUE= "B02"
#     GREEN="B03"
#     RED=  "B04"
#     NIR=  "B08"
class BandIndex_l3(IntEnum):
    BLUE=  0   # B02
    GREEN= 1   # B03
    RED=   2   # B04
    NIR=   3   # B08

class ProcessStrategy(ABC):

    @classmethod
    @abstractmethod
    def id(cls) -> str:
        raise NotImplementedError

    @classmethod
    @abstractmethod
    def num_of_features(cls)-> int:
        raise NotImplementedError

    _all_strategies: dict[str, ProcessStrategy] = {}

    def __init_subclass__(cls, **kwargs) -> None:
        super().__init_subclass__(**kwargs)
        cls._all_strategies[cls.id()] = type[cls]

    @classmethod
    def get_strategy(cls, strategy_id: str) -> ProcessStrategy:
        return cls._all_strategies[strategy_id]

    @abstractmethod
    def preprocess(self, in_data: NDArray[np.floating]) -> NDArray[np.floating]:
        raise NotImplementedError

    @staticmethod
    def digitalN_to_reflectance(values:np.ndarray) -> np.ndarray:
        return values/1000



class AllBandsStrategy(ProcessStrategy):

    @classmethod
    def id(cls) -> str:
        return "AllBands"

    @classmethod
    def num_of_features(cls) -> int:
        return 4

    def preprocess(self, in_data:np.ndarray) -> np.ndarray:
        return ProcessStrategy.digitalN_to_reflectance(in_data)



class NDVIStrategy(ProcessStrategy):
    @classmethod
    def id(cls) -> str:
        return "NDVI"

    @classmethod
    def num_of_features(cls) -> int:
        return 1

    def preprocess(self, in_data:np.ndarray) -> np.ndarray:
        nir=in_data[:, BandIndex_l3.NIR]
        red=in_data[:, BandIndex_l3.RED]

        div = nir+red
        #ndvi=np.where(div==0, -5, (nir-red)/div)
        return  ((nir-red)/div).reshape(-1, 1)


    class NDTIStrategy(ProcessStrategy):
        @classmethod
        def id(cls) -> str:
            return "NDTI"

        @classmethod
        def num_of_features(cls) -> int:
            return 1

        def preprocess(self, in_data: NDArray[np.floating]) -> NDArray[np.floating]:
            red = in_data[:, BandIndex_l3.RED]
            green = in_data[:, BandIndex_l3.GREEN]

            div = red+green
            # NO zero test
            return (red-green)/(div)

