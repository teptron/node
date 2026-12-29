// SPDX-License-Identifier: MIT
pragma solidity ^0.8.20;

/// TRX of many people, staked by one contract. It votes with all of it and stakes
/// the rewards as well. Whoever leaves waits as long as the network makes a stake
/// wait. An example for memnode (../year.rs), not meant for real money.
contract Savings {
    struct Exit { address payable owner; uint256 amount; }

    address private immutable representative;
    mapping(address => uint256) public shares;
    uint256 public totalShares;
    uint256 public staked;
    mapping(uint256 => Exit) private exits;
    uint256 private next;
    uint256 private last;

    event Rewarded(uint256 reward);
    event Paid(address indexed owner, uint256 amount);

    constructor(address representative_) { representative = representative_; }

    function deposit() external payable {
        uint256 part = totalShares == 0 ? msg.value : msg.value * totalShares / staked;
        shares[msg.sender] += part;
        totalShares += part;
        _stake(msg.value);
    }

    /// Takes the reward of the votes and stakes it. The network pays once a day.
    function compound() external {
        uint256 reward = withdrawreward();
        _stake(reward);
        emit Rewarded(reward);
    }

    function leave() external {
        uint256 part = shares[msg.sender];
        uint256 amount = part * staked / totalShares;
        delete shares[msg.sender];
        totalShares -= part;
        staked -= amount;
        unfreezebalancev2(amount, 1);
        if (staked != 0) _vote();
        exits[last++] = Exit(payable(msg.sender), amount);
    }

    /// Pays those whose waiting is over, in the order they left.
    function pay() external {
        withdrawexpireunfreeze();
        while (next < last && exits[next].amount <= address(this).balance) {
            Exit memory exit = exits[next];
            delete exits[next++];
            exit.owner.transfer(exit.amount);
            emit Paid(exit.owner, exit.amount);
        }
    }

    function _stake(uint256 amount) private {
        staked += amount;
        freezebalancev2(amount, 1);
        _vote();
    }

    function _vote() private {
        address[] memory to = new address[](1);
        uint256[] memory votes = new uint256[](1);
        to[0] = representative;
        votes[0] = staked / 1 trx;
        vote(to, votes);
    }
}
